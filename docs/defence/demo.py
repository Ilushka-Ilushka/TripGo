"""Run against a local TripGo test instance. Creates one completed trip per run."""
import argparse
import json
import uuid
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--basic', action='store_true', help='ЛР1–2: пропустить координаты')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--step', action='store_true', help='Пауза перед каждым запросом')
    args = parser.parse_args()
    base = f'http://127.0.0.1:{args.port}'

    def request(method, path, expected, body=None, **fields):
        if args.step:
            input('Enter → ' + method + ' ' + path)
        data = json.dumps(body).encode() if body is not None else None
        headers = {'Content-Type': 'application/json'} if data else {}
        try:
            response = urlopen(Request(base + path, data=data, headers=headers, method=method), timeout=5)
        except HTTPError as exc:
            response = exc
        with response:
            value = json.load(response)
            print(f'{response.code}  {method:4}  {path}  {value.get("code", value.get("status", ""))}')
            if response.code != expected or any(value.get(k) != v for k, v in fields.items()):
                raise SystemExit(f'Неожиданный ответ: {value}')
            return value

    request('GET', '/ready', 200, status='ok')
    trips = '/api/v1/trips'
    data = dict(user_id=str(uuid.uuid4()), driver_id=str(uuid.uuid4()), price=1450,
                start_point=dict(latitude=59.9398, longitude=30.3146),
                end_point=dict(latitude=59.929, longitude=30.3626))
    trip = request('POST', trips, 201, data, status='active')
    path = trips + '/' + trip['id']
    print('     trip_id:', trip['id'])
    request('POST', trips, 409, {**data, 'user_id': str(uuid.uuid4())}, code='driver_busy')
    if not args.basic:
        point = dict(coordinates=dict(latitude=59.9343, longitude=30.3351),
                     recorded_at=datetime.now(timezone.utc).isoformat())
        saved = request('POST', path + '/positions', 201, point, trip_id=trip['id'])
        route = request('GET', path + '/positions', 200)['positions']
        if [p['id'] for p in route] != [saved['id']]:
            raise SystemExit('Маршрут не совпал с сохранённой точкой')
        print('     Точка маршрута:', route[0]['coordinates'])
    finished = request('POST', path + '/finish', 200, status='completed')
    request('POST', path + '/finish', 409, code='trip_completed')
    persisted = request('GET', path, 200, status='completed')
    # PostgreSQL stores microseconds; equivalent UTC offsets may differ on readback.
    def moment(row):
        return datetime.fromisoformat(row['finished_at'].replace('Z', '+00:00'))
    if moment(persisted) != moment(finished):
        raise SystemExit('Изменилось время завершения поездки')
    print('     Время завершения не изменилось:', finished['finished_at'])


if __name__ == '__main__':
    try:
        main()
    except (URLError, TimeoutError, ValueError, KeyError) as error:
        raise SystemExit(f'Демо остановлено: {error}') from error
