"""Daily HH:MM schedules persisted to a JSON state file, shared by light and switch.

A model mixes in `Scheduled`, sets `_normalize_schedule` (a staticmethod that
validates one row) and `_fire_schedule` (what a due row does), and calls
`_start_schedules(attrs)` from reconfigure and `_stop_schedules()` from close.
"""

import asyncio
import json
import logging
import re
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger(__name__)

SCHEMA_VERSION = 1
BG_LOOP_INTERVAL_SEC = 60
CATCH_UP_WINDOW_MIN = 30

_TIME_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def new_id() -> str:
    return uuid.uuid4().hex[:8]


def parse_hhmm(value: Any) -> tuple[int, int]:
    if not isinstance(value, str):
        raise ValueError("`time` must be HH:MM")
    m = _TIME_RE.match(value)
    if not m:
        raise ValueError("`time` must be HH:MM")
    h, mi = int(m.group(1)), int(m.group(2))
    if not (0 <= h < 24 and 0 <= mi < 60):
        raise ValueError("`time` out of range")
    return h, mi


def normalize_days(days: Any) -> list[int]:
    """0..6 = Mon..Sun. Empty list = every day.

    Protobuf serializes numeric fields as doubles, so [0,1,2] arrives as
    [0.0, 1.0, 2.0]. Coerce int-valued floats.
    """
    if days is None:
        return []
    if not isinstance(days, list):
        raise ValueError("`days_of_week` must be a list of integers 0..6")
    out: set[int] = set()
    for d in days:
        if isinstance(d, bool):
            raise ValueError("`days_of_week` values must be integers 0..6")
        if isinstance(d, int):
            di = d
        elif isinstance(d, float) and d.is_integer():
            di = int(d)
        else:
            raise ValueError("`days_of_week` values must be integers 0..6")
        if not 0 <= di <= 6:
            raise ValueError("`days_of_week` values must be integers 0..6")
        out.add(di)
    return sorted(out)


def _empty_state() -> dict:
    return {"schema_version": SCHEMA_VERSION, "schedules": []}


class Scheduled:
    _schedule_state_path: str = ""
    _schedule_state: dict | None = None
    _schedule_lock: asyncio.Lock | None = None
    _schedule_task: asyncio.Task | None = None

    @staticmethod
    def _normalize_schedule(raw: dict) -> dict:
        raise NotImplementedError

    async def _fire_schedule(self, schedule: dict) -> None:
        raise NotImplementedError

    def _start_schedules(self, attrs: dict) -> None:
        self._schedule_lock = asyncio.Lock()
        self._schedule_state = self._load_and_seed_state(attrs)
        self._stop_schedules()
        try:
            self._schedule_task = asyncio.create_task(self._bg_loop())
        except RuntimeError:
            self._schedule_task = None

    def _stop_schedules(self) -> None:
        if self._schedule_task and not self._schedule_task.done():
            self._schedule_task.cancel()

    def _schedule_list(self) -> list[dict]:
        return list((self._schedule_state or {}).get("schedules", []))

    def _load_and_seed_state(self, attrs: dict) -> dict:
        loaded = self._load_state()
        state = _empty_state()
        if isinstance(loaded.get("schedules"), list):
            state["schedules"] = loaded["schedules"]
        if not state["schedules"]:
            seed_raw = attrs.get("schedules") or []
            for entry in seed_raw:
                try:
                    state["schedules"].append(self._normalize_schedule(entry))
                except ValueError as e:
                    LOGGER.warning("dropping malformed seed schedule: %s", e)
        return state

    def _load_state(self) -> dict:
        path = Path(self._schedule_state_path).expanduser()
        if not path.exists():
            return _empty_state()
        try:
            loaded = json.loads(path.read_text())
        except Exception as e:
            LOGGER.warning("failed to load state from %s: %s", path, e)
            return _empty_state()
        if not isinstance(loaded, dict):
            return _empty_state()
        merged = _empty_state()
        if isinstance(loaded.get("schedules"), list):
            valid = []
            for entry in loaded["schedules"]:
                try:
                    valid.append(self._normalize_schedule(entry))
                except ValueError as e:
                    LOGGER.warning("dropping malformed persisted schedule: %s", e)
            merged["schedules"] = valid
        if loaded.get("schema_version") == SCHEMA_VERSION:
            merged["schema_version"] = SCHEMA_VERSION
        return merged

    def _save_state(self) -> None:
        """Atomic write. Caller must hold _schedule_lock."""
        assert self._schedule_state is not None
        path = Path(self._schedule_state_path).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(self._schedule_state, indent=2))
        tmp.replace(path)

    def _find_schedule(self, sid: str) -> dict | None:
        for s in (self._schedule_state or {}).get("schedules", []):
            if s.get("id") == sid:
                return s
        return None

    async def _bg_loop(self) -> None:
        while True:
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                LOGGER.warning("bg loop tick failed: %s", e)
            await asyncio.sleep(BG_LOOP_INTERVAL_SEC)

    async def _tick(self) -> None:
        assert self._schedule_state is not None
        assert self._schedule_lock is not None
        now_local = datetime.now().astimezone()
        state_changed = False
        async with self._schedule_lock:
            for schedule in list(self._schedule_state.get("schedules", [])):
                try:
                    if await self._process_schedule(schedule, now_local):
                        state_changed = True
                except Exception as e:
                    LOGGER.warning("failed to process schedule %s: %s", schedule.get("id"), e)
            if state_changed:
                self._save_state()

    async def _process_schedule(self, schedule: dict, now_local: datetime) -> bool:
        if not schedule.get("enabled", True):
            return False
        try:
            h, mi = parse_hhmm(schedule.get("time"))
        except ValueError:
            return False
        today_fire = now_local.replace(hour=h, minute=mi, second=0, microsecond=0)
        if now_local < today_fire:
            return False
        dows = schedule.get("days_of_week") or []
        if dows and now_local.weekday() not in dows:
            return False

        last_proc_iso = schedule.get("last_processed_at")
        if last_proc_iso:
            try:
                last_proc = datetime.fromisoformat(last_proc_iso).astimezone(now_local.tzinfo)
                if last_proc >= today_fire:
                    return False
            except ValueError:
                pass

        age_min = (now_local - today_fire).total_seconds() / 60
        if age_min > CATCH_UP_WINDOW_MIN:
            LOGGER.warning(
                "missed schedule %s at %s (%.0f min past catch-up window)",
                schedule.get("id"),
                today_fire.isoformat(),
                age_min - CATCH_UP_WINDOW_MIN,
            )
            schedule["last_processed_at"] = today_fire.astimezone(UTC).isoformat()
            return True

        fired_at_iso = datetime.now(UTC).isoformat()
        try:
            await self._fire_schedule(schedule)
            schedule["last_fired_at"] = fired_at_iso
        except Exception as e:
            LOGGER.warning("schedule %s failed: %s", schedule.get("id"), e)
        schedule["last_processed_at"] = fired_at_iso
        return True

    async def _add_schedule(self, payload: Any) -> dict:
        assert self._schedule_state is not None
        assert self._schedule_lock is not None
        schedule = self._normalize_schedule({**(payload or {}), "id": new_id()})
        async with self._schedule_lock:
            self._schedule_state["schedules"].append(schedule)
            self._save_state()
        return {"ok": True, "schedule": schedule}

    async def _modify_schedule(self, payload: Any) -> dict:
        assert self._schedule_state is not None
        assert self._schedule_lock is not None
        if not isinstance(payload, dict) or not payload.get("id"):
            raise ValueError("`id` is required")
        async with self._schedule_lock:
            existing = self._find_schedule(str(payload["id"]))
            if existing is None:
                raise ValueError(f"no schedule with id={payload['id']!r}")
            merged = {**existing}
            for k, v in payload.items():
                if v is not None or k == "days_of_week":
                    merged[k] = v
            normalized = self._normalize_schedule(merged)
            normalized["id"] = existing["id"]
            for k in ("last_processed_at", "last_fired_at"):
                if k not in payload:
                    normalized[k] = existing.get(k)
            schedules = self._schedule_state["schedules"]
            for i, s in enumerate(schedules):
                if s["id"] == existing["id"]:
                    schedules[i] = normalized
                    break
            self._save_state()
        return {"ok": True, "schedule": normalized}

    async def _delete_schedule(self, payload: Any) -> dict:
        assert self._schedule_state is not None
        assert self._schedule_lock is not None
        sid = payload if isinstance(payload, str) else (payload or {}).get("id")
        if not isinstance(sid, str) or not sid:
            raise ValueError("`id` is required")
        async with self._schedule_lock:
            schedules = self._schedule_state["schedules"]
            remaining = [s for s in schedules if s.get("id") != sid]
            if len(remaining) == len(schedules):
                raise ValueError(f"no schedule with id={sid!r}")
            self._schedule_state["schedules"] = remaining
            self._save_state()
        return {"ok": True, "id": sid}

    async def _set_schedule_enabled(self, payload: Any) -> dict:
        assert self._schedule_state is not None
        assert self._schedule_lock is not None
        if not isinstance(payload, dict) or not payload.get("id"):
            raise ValueError("`id` is required")
        sid = str(payload["id"])
        enabled = bool(payload.get("enabled"))
        async with self._schedule_lock:
            live = self._find_schedule(sid)
            if live is None:
                raise ValueError(f"no schedule with id={sid!r}")
            live["enabled"] = enabled
            self._save_state()
        return {"ok": True, "id": sid, "enabled": enabled}

    async def _schedule_command(self, cmd: str, command: Mapping[str, Any]) -> dict | None:
        """Handle a schedule do_command verb; None if `cmd` isn't one."""
        if cmd == "add_schedule":
            return await self._add_schedule(command.get("schedule") or command)
        if cmd == "modify_schedule":
            return await self._modify_schedule(command.get("schedule") or command)
        if cmd == "delete_schedule":
            return await self._delete_schedule(command)
        if cmd == "set_schedule_enabled":
            return await self._set_schedule_enabled(command)
        return None
