import asyncio
import logging
import os
import re
import secrets
import time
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
    period_ids = {p['id'] for p in periods}
    for row in data['rasp']:
        name = str(row.get('aud') or row.get('name') or '').strip()
        day = str(row.get('date') or '')[:10]
        pid = row.get('timeZanID')
        if name in rooms:
            if pid in period_ids:
                occupied.setdefault((day, pid), set()).add(name)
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
                          'free': [name for name in rooms if name not in blocked] if available else []})
    return {'rooms': list(rooms.values()), 'periods': periods, 'days': days, 'cells': cells,
            'fetchedAt': datetime.now(MOSCOW).isoformat(), 'bookingUrl': BOOKING_URL,
            'includesReservations': True}


async def fetch_week(start, force=False):
    key = start.isoformat()
    async with locks.setdefault(key, asyncio.Lock()):
        saved = cache.get(key)
        if saved and not force and time.monotonic() - saved[0] < 300:
            return saved[1]
        for attempt in range(2):
            token = await access_token()
            try:
                async with gate:
                    r = await app.state.http.get('/api/Rasp/Summaries', params={
                        'start': key, 'end': (start + timedelta(days=6)).isoformat(),
                        'includeClassic': 'true', 'type': 1
                    }, headers={'Authorization': 'Bearer ' + token})
                p = r.json()
            except (httpx.HTTPError, ValueError):
                raise HTTPException(502, 'ЭИОС не вернула актуальные данные о занятиях и бронях. Непроверенные аудитории не показываются свободными.')
            if r.status_code == 200 and p.get('state') == 1:
                result = normalize_summary(p.get('data'), start)
                break
            if attempt == 0:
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


@app.get('/api/week')
async def week(start: date):
    now = datetime.now(MOSCOW).date()
    if abs((start - now).days) > 370:
        raise HTTPException(400, 'Выберите дату в пределах года от текущей.')
    return await fetch_week(start)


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
