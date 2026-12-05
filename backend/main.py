import asyncio
import logging
import os
import re
import secrets
import time
from collections import Counter
from contextlib import asynccontextmanager, suppress
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, HTTPException

BASE = 'https://eios.kosgos.ru'
BOOKING_URL = BASE + '/WebApp/#/RaspManager/AudsReservation'
MOSCOW = ZoneInfo('Europe/Moscow')
cache = {}
locks = {}
fallback_locks = {}
detail_cache = {}
detail_locks = {}
auth_lock = asyncio.Lock()
gate = asyncio.Semaphore(3)
log = logging.getLogger('room-finder')


@asynccontextmanager
async def lifespan(app):
    app.state.http = httpx.AsyncClient(base_url=BASE, timeout=40, follow_redirects=False)
    app.state.token = None
    app.state.token_until = 0
    app.state.auth_retry = 0
    app.state.fingerprint = 'rooms1072-' + secrets.token_hex(16)
    task = asyncio.create_task(daily_refresh())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        await app.state.http.aclose()


app = FastAPI(title='Свободная аудитория · 1072', lifespan=lifespan,
              docs_url=None, redoc_url=None, openapi_url=None)


async def access_token():
    async with auth_lock:
        now = time.monotonic()
        if app.state.token and now < app.state.token_until:
            return app.state.token
        if now < app.state.auth_retry:
            raise HTTPException(503, 'Получение данных ЭИОС временно недоступно. Повторите позже.')
        username = os.environ.get('EIOS_USERNAME')
        password = os.environ.get('EIOS_PASSWORD')
        if not username or not password:
            raise HTTPException(503, 'Серверный доступ к ЭИОС ещё не настроен.')
        try:
            r = await app.state.http.post('/api/tokenauth', json={
                'userName': username, 'password': password, 'redirect': False,
                'fingerprint': app.state.fingerprint, 'isParent': False
            }, headers={'Short-Live-Session': 'true'})
            p = r.json()
            d = p.get('data') or {}
            inner = d.get('data') or {}
            token = d.get('accessToken') or (inner.get('accessToken') if isinstance(inner, dict) else None)
            if r.status_code != 200 or p.get('state') != 1 or not token:
                raise ValueError('Authentication not confirmed')
        except (httpx.HTTPError, ValueError, TypeError, AttributeError):
            app.state.auth_retry = now + 300
            raise HTTPException(503, 'ЭИОС не подтвердила серверный доступ. Требуется проверка настроек доступа администратором сайта.')
        app.state.token = token
        app.state.token_until = time.monotonic() + 2700
        return token


@app.get('/api/health')
async def health():
    return {'status': 'ok'}


def plain_text(value, limit=500):
    if not isinstance(value, (str, int, float)):
        return ''
    return re.sub(r'<[^>]*>', '', str(value)).strip()[:limit]


def normalize_event(row, detailed=False):
    reservation = bool(row.get('isReservation'))
    educational = bool(row.get('isEducational'))
    groups = row.get('groups') or row.get('group') or row.get('группа') or []
    if isinstance(groups, str):
        groups = [groups]
    if not isinstance(groups, list):
        groups = []
    return {
        'kind': 'reservation' if reservation else 'lesson' if educational else 'event',
        'subject': 'Бронирование' if reservation else plain_text(row.get('dis') or row.get('discipline') or row.get('дисциплина')) or ('Занятие' if educational else 'Мероприятие'),
        'teacher': plain_text(row.get('teacher') if detailed else row.get('prepod') or row.get('teacher')),
        'groups': list(dict.fromkeys(t for g in groups if (t := plain_text(g, 150)))),
        'typeWork': plain_text(row.get('typeWork'), 100),
    }


def normalize_summary(data, start):
    if not isinstance(data, dict) or not all(isinstance(data.get(k), list) for k in ('items', 'rasp', 'dates', 'times')):
        raise HTTPException(502, 'Формат сводки ЭИОС изменился. Свободные аудитории не определены.')
    periods = []
    for t in data['times']:
        pid = t.get('timeZanID')
        begin, end = str(t.get('beginZan') or ''), str(t.get('endZan') or '')
        if isinstance(pid, int) and 1 <= pid <= 12 and re.fullmatch(r'\d{2}:\d{2}', begin) and re.fullmatch(r'\d{2}:\d{2}', end) and begin < end:
            periods.append({'id': pid, 'label': str(t.get('numZan') or pid), 'start': begin, 'end': end})
    periods.sort(key=lambda t: t['start'])
    if not periods:
        raise HTTPException(502, 'ЭИОС не вернула сетку учебных пар.')
    rooms = {}
    for item in data['items']:
        name = str(item.get('name') or '').strip()
        # Exclude organisations, independent work and other non-room placeholders.
        if item.get('exists') is False or not re.match(r'^[^\s-]{1,14}-', name):
            continue
        capacity = item.get('capacity')
        try:
            capacity = int(capacity) if capacity else None
        except (ValueError, TypeError):
            capacity = None
        rooms[name] = {'id': name, 'name': name, 'building': name.split('-', 1)[0],
                       'campus': str(item.get('campus') or ''),
                       'capacity': capacity if capacity and capacity > 0 else None,
                       'equipment': str(item.get('equipment') or '')[:1000]}
    if not rooms:
        raise HTTPException(502, 'В сводке не найдены аудитории.')
    # Every event blocks the room, including isReservation and non-educational events.
    occupied = {}
    events = {}
    period_ids = {p['id'] for p in periods}
    for row in data['rasp']:
        name = str(row.get('aud') or row.get('name') or '').strip()
        day = str(row.get('date') or '')[:10]
        pid = row.get('timeZanID')
        if name in rooms:
            if pid in period_ids:
                occupied.setdefault((day, pid), set()).add(name)
                event = normalize_event(row)
                bucket = events.setdefault((day, pid), {}).setdefault(name, [])
                if event not in bucket:
                    bucket.append(event)
            elif row.get('isReservation'):
                # An unrecognised booking interval must not make a room appear free.
                for period_id in period_ids:
                    occupied.setdefault((day, period_id), set()).add(name)
    known_dates = {str(d)[:10] for d in data['dates']}
    cells = []
    days = [(start + timedelta(days=n)).isoformat() for n in range(7)]
    for day in days:
        for period in periods:
            available = day in known_dates
            blocked = occupied.get((day, period['id']), set())
            cells.append({'date': day, 'periodId': period['id'], 'known': available,
                          'events': events.get((day, period['id']), {}) if available else {},
                          'free': [name for name in rooms if name not in blocked] if available else []})
    return {'rooms': list(rooms.values()), 'periods': periods, 'days': days, 'cells': cells,
            'fetchedAt': datetime.now(MOSCOW).isoformat(), 'bookingUrl': BOOKING_URL,
            'includesReservations': True}


async def add_room_schedule_links(result, start):
    year_start = start.year if start.month >= 9 else start.year - 1
    year = f'{year_start}-{year_start + 1}'
    try:
        async with gate:
            response = await app.state.http.get('/api/raspAudlist', params={'year': year})
        payload = response.json()
        if response.status_code != 200 or payload.get('state') != 1:
            return
        rows = payload.get('data')
        if not isinstance(rows, list):
            return
        # A name must identify exactly one directory entry; never guess an ID.
        matches = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            name, room_id = plain_text(row.get('name')), row.get('id')
            if name and type(room_id) is int and room_id > 0:
                matches.setdefault(name, set()).add(room_id)
        for room in result['rooms']:
            ids = matches.get(room['name'], set())
            if len(ids) == 1:
                room['scheduleUrl'] = f'{BASE}/WebApp/#/Rasp/Aud/{next(iter(ids))}/{year}'
    except (httpx.HTTPError, ValueError, TypeError, AttributeError):
        log.warning('Room schedule directory unavailable; keeping room availability data')


async def fetch_full_week(start, force=False):
    key = start.isoformat()
    async with locks.setdefault(key, asyncio.Lock()):
        saved = cache.get(key)
        if saved and not force and time.monotonic() - saved[0] < 300:
            return saved[1]
        for attempt in range(3):
            token = await access_token()
            try:
                async with gate:
                    r = await app.state.http.get('/api/Rasp/Summaries', params={
                        'start': key, 'end': (start + timedelta(days=6)).isoformat(),
                        'includeClassic': 'true', 'type': 1
                    }, headers={'Authorization': 'Bearer ' + token})
                # EIOS can append an HTML error page to a JSON 401 response.
                # Inspect status before decoding so an expired session is refreshed.
                if r.status_code in (401, 403):
                    log.warning('EIOS summary rejected session: status=%s attempt=%s', r.status_code, attempt + 1)
                    if attempt < 2:
                        if app.state.token == token:
                            app.state.token = None
                            app.state.token_until = 0
                        continue
                    raise HTTPException(503, 'ЭИОС не подтвердила доступ к сводке после обновления сеанса. Требуется проверка прав учётной записи.')
                r.raise_for_status()
                p = r.json()
                if not isinstance(p, dict):
                    raise ValueError('Unexpected summary response')
            except (httpx.HTTPError, ValueError) as exc:
                # Never log tokens, response bodies or credentials.
                status = r.status_code if isinstance(exc, httpx.HTTPStatusError) else None
                log.warning('EIOS summary request failed: error=%s status=%s attempt=%s', type(exc).__name__, status, attempt + 1)
                if attempt < 2 and (status is None or status == 429 or status >= 500):
                    await asyncio.sleep(attempt + 1)
                    continue
                raise HTTPException(502, 'ЭИОС временно не вернула актуальные данные о занятиях и бронях. Повторите загрузку позже. Непроверенные аудитории не показываются свободными.')
            if p.get('state') == 1:
                result = normalize_summary(p.get('data'), start)
                await add_room_schedule_links(result, start)
                break
            log.warning('EIOS summary returned unsuccessful state: attempt=%s', attempt + 1)
            if attempt < 2:
                if app.state.token == token:
                    app.state.token = None
                    app.state.token_until = 0
                continue
            raise HTTPException(503, 'Сводка ЭИОС недоступна с текущими правами. Свободные аудитории не определены.')
        cache[key] = (time.monotonic(), result)
        while len(cache) > 16:
            oldest = min(cache, key=lambda k: cache[k][0])
            cache.pop(oldest, None)
        for old in list(locks):
            if old != key and old not in cache and not locks[old].locked():
                locks.pop(old, None)
        return result


async def fetch_classic_week(start):
    year_start = start.year if start.month >= 9 else start.year - 1
    year = f'{year_start}-{year_start + 1}'
    try:
        response = await app.state.http.get('/api/raspAudlist', params={'year': year}, timeout=8)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or payload.get('state') != 1 or not isinstance(payload.get('data'), list):
            raise ValueError('Invalid room directory')
        directory = [r for r in payload['data'] if isinstance(r, dict)
                     and type(r.get('id')) is int and r['id'] > 0
                     and re.match(r'^[^\s-]{1,14}-', str(r.get('name') or ''))]
    except (httpx.HTTPError, ValueError, TypeError):
        raise HTTPException(502, 'Недоступны и бронирования, и справочник расписания ЭИОС. Повторите загрузку позже.')
    public_gate = asyncio.Semaphore(6)
    async def read_room(room):
        try:
            async with public_gate:
                response = await app.state.http.get('/api/Rasp', params={
                    'idAudLine': room['id'], 'sdate': start.isoformat(), 'year': year
                }, timeout=12)
            response.raise_for_status()
            payload = response.json()
            data = payload.get('data') if isinstance(payload, dict) else None
            if payload.get('state') != 1 or not isinstance(data, dict) or data.get('isCyclicalSchedule') or not isinstance(data.get('rasp'), list):
                return None
            return room, data['rasp']
        except (httpx.HTTPError, ValueError, TypeError, AttributeError):
            return None
    tasks = [asyncio.create_task(read_room(room)) for room in directory]
    if not tasks:
        raise HTTPException(502, 'В справочнике расписания ЭИОС не найдены аудитории.')
    try:
        done, pending = await asyncio.wait(tasks, timeout=30)
        results = [task.result() for task in done if not task.cancelled()]
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    confirmed = [result for result in results if result is not None]
    if not confirmed:
        raise HTTPException(502, 'Бронирования недоступны; расписание занятий ЭИОС также не ответило. Повторите загрузку позже.')
    # Derive the actual lesson grid from EIOS, not from invented local times.
    slots = {}
    for room, rows in confirmed:
        for row in rows:
            if not isinstance(row, dict):
                continue
            pid, begin, end = row.get('номерЗанятия'), row.get('начало'), row.get('конец')
            if type(pid) is int and 1 <= pid <= 12 and isinstance(begin, str) and isinstance(end, str) and re.fullmatch(r'\d{2}:\d{2}', begin) and re.fullmatch(r'\d{2}:\d{2}', end) and begin < end:
                slots.setdefault(pid, Counter())[(begin, end)] += 1
    times = []
    for pid, candidates in slots.items():
        begin, end = candidates.most_common(1)[0][0]
        times.append({'timeZanID': pid, 'numZan': pid, 'beginZan': begin, 'endZan': end})
    days = [(start + timedelta(days=n)).isoformat() for n in range(7)]
    events = []
    for room, rows in confirmed:
        for row in rows:
            if not isinstance(row, dict):
                continue
            day = str(row.get('дата') or '')[:10]
            if day not in days:
                continue
            begin, end = row.get('начало'), row.get('конец')
            for slot in times:
                # Block every overlapping pair, even for irregular event durations.
                overlap = isinstance(begin, str) and isinstance(end, str) and begin < slot['endZan'] and end > slot['beginZan']
                if overlap or row.get('номерЗанятия') == slot['timeZanID']:
                    events.append({'aud': room['name'], 'date': day, 'timeZanID': slot['timeZanID'], 'isEducational': True})
    result = normalize_summary({'items': [room for room, rows in confirmed], 'rasp': events, 'times': times, 'dates': days}, start)
    ids = {room['name']: room['id'] for room, rows in confirmed}
    for room in result['rooms']:
        room['scheduleUrl'] = f"{BASE}/WebApp/#/Rasp/Aud/{ids[room['name']]}/{year}"
    result['includesReservations'] = False
    result['warning'] = 'Бронирования недоступны — показано только расписание занятий ЭИОС. Возможные брони не учтены.'
    missing = len(directory) - len(confirmed)
    if missing:
        result['warning'] += f' Не получено расписание {missing} аудиторий; они исключены из результатов.'
    return result


async def fetch_week(start, force=False):
    key = start.isoformat()
    async with fallback_locks.setdefault(key, asyncio.Lock()):
        try:
            # Do not let a slow booking service indefinitely block the public timetable.
            return await asyncio.wait_for(fetch_full_week(start, force), timeout=15)
        except (HTTPException, asyncio.TimeoutError):
            log.warning('Full EIOS summary unavailable; using public classroom timetable')
        result = await fetch_classic_week(start)
        cache[key] = (time.monotonic(), result)
        while len(cache) > 16:
            cache.pop(min(cache, key=lambda k: cache[k][0]), None)
        return result


@app.get('/api/week')
async def week(start: date):
    now = datetime.now(MOSCOW).date()
    if abs((start - now).days) > 370:
        raise HTTPException(400, 'Выберите дату в пределах года от текущей.')
    return await fetch_week(start)


@app.get('/api/room-events')
async def room_events(room: str, day: date, period_id: int):
    now = datetime.now(MOSCOW).date()
    if abs((day - now).days) > 370 or len(room) > 150:
        raise HTTPException(400, 'Проверьте аудиторию и дату.')
    start = day - timedelta(days=day.weekday())
    summary = await fetch_week(start)
    if room not in {r['id'] for r in summary['rooms']}:
        raise HTTPException(404, 'Аудитория не найдена в сводке.')
    cell = next((c for c in summary['cells'] if c['date'] == day.isoformat() and c['periodId'] == period_id), None)
    if not cell or not cell['known']:
        raise HTTPException(502, 'Нет подтверждённых данных об этой паре.')
    if room in cell['free']:
        return {'events': [], 'confirmed': True}
    key = (room, day.isoformat(), period_id)
    async with detail_locks.setdefault(key, asyncio.Lock()):
        saved = detail_cache.get(key)
        if saved and time.monotonic() - saved[0] < 300:
            return saved[1]
        token = await access_token()
        try:
            async with gate:
                r = await app.state.http.get('/api/Rasp/Summaries/Details', params={
                    'name': room, 'date': day.isoformat(), 'timeZanID': period_id,
                    'type': 1, 'includeClassic': 'true'
                }, headers={'Authorization': 'Bearer ' + token})
            p = r.json()
        except (httpx.HTTPError, ValueError):
            raise HTTPException(502, 'Не удалось получить сведения о занятиях.')
        d = p.get('data') or {}
        if r.status_code != 200 or p.get('state') != 1 or not isinstance(d.get('lessons'), list):
            raise HTTPException(502, 'ЭИОС не вернула сведения о занятиях.')
        result = {'events': [normalize_event(row, detailed=True) for row in d['lessons']],
                  'confirmed': bool(d['lessons'])}
        detail_cache[key] = (time.monotonic(), result)
        if len(detail_cache) > 500:
            for old in sorted(detail_cache, key=lambda k: detail_cache[k][0])[:100]:
                detail_cache.pop(old, None)
        for old in list(detail_locks):
            if old != key and old not in detail_cache and not detail_locks[old].locked():
                detail_locks.pop(old, None)
        return result


async def daily_refresh():
    while True:
        now = datetime.now(MOSCOW)
        target = now.replace(hour=18, minute=0, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        await asyncio.sleep((target - now).total_seconds())
        keys = list(cache)
        results = await asyncio.gather(*(fetch_week(date.fromisoformat(k), force=True) for k in keys), return_exceptions=True)
        failed = sum(isinstance(r, BaseException) for r in results)
        log.warning('Daily room availability refresh completed: %s weeks, %s unavailable', len(keys), failed)
