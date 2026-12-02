"""A deliberately bounded CLI worker: only the built-in sum handler executes."""
import argparse
import json
from .store import Store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default='relay.db')
    commands = parser.add_subparsers(dest='command', required=True)
    submit = commands.add_parser('submit')
    submit.add_argument('key')
    submit.add_argument('payload', help='JSON object with a numbers array')
    commands.add_parser('drain')
    commands.add_parser('metrics')
    show = commands.add_parser('show')
    show.add_argument('id')
    args = parser.parse_args()
    store = Store(args.db)
    try:
        if args.command == 'submit':
            print(store.submit(args.key, json.loads(args.payload)))
        elif args.command == 'metrics':
            print(json.dumps(store.metrics(), sort_keys=True))
        elif args.command == 'show':
            print(json.dumps({'job': store.get(args.id), 'events': store.events(args.id)}))
        else:
            while (job := store.claim()) is not None:
                try:
                    payload = json.loads(job['payload'])
                    values = payload['numbers']
                    if not isinstance(values, list) or any(type(v) not in (int, float) for v in values):
                        raise ValueError('numbers must be an array of numbers')
                    store.complete(job['id'], job['token'], sum(values))
                except (ValueError, TypeError, KeyError, OverflowError) as error:
                    store.fail(job['id'], job['token'], error)
            print(json.dumps(store.metrics(), sort_keys=True))
    finally:
        store.close()


if __name__ == '__main__':
    main()
