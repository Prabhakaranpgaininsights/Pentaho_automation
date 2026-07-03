#!/usr/bin/env python
"""Django's command-line utility for administrative tasks."""
import os
import sys


def main():
    """Run administrative tasks."""
    os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'ktr_generator.settings')

    # Start ngrok tunnel only for the actual runserver process,
    # not the Django autoreloader's watcher process
    if len(sys.argv) > 1 and sys.argv[1] == 'runserver' and os.environ.get('RUN_MAIN') == 'true':
        from pyngrok import ngrok, conf

        conf.get_default().auth_token = "3CQxjey6QLm63PwuYb5zehBmx34_56YyyEtyWzZJM7f441Szy"

        # Default Django port is 8000 unless specified otherwise in the command
        port = 8000
        for arg in sys.argv[2:]:
            if arg.isdigit():
                port = int(arg)
            elif ':' in arg and arg.split(':')[-1].isdigit():
                port = int(arg.split(':')[-1])

        public_url = ngrok.connect(port, "http")
        print(f" * ngrok tunnel: {public_url} -> http://127.0.0.1:{port}")

    try:
        from django.core.management import execute_from_command_line
    except ImportError as exc:
        raise ImportError(
            "Couldn't import Django. Are you sure it's installed and "
            "available on your PYTHONPATH environment variable? Did you "
            "forget to activate a virtual environment?"
        ) from exc
    execute_from_command_line(sys.argv)


if __name__ == '__main__':
    main()