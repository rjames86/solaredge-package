from os import environ

solaredge_site_id = environ.get('SOLAREDGE_SITE_ID')

# "Site Access" OAuth app credentials (see oauth.py / bootstrap_oauth.py).
solaredge_client_id = environ.get('SOLAREDGE_CLIENT_ID')
solaredge_client_secret = environ.get('SOLAREDGE_CLIENT_SECRET')

MAX_DAYS_PER_REQUEST = int(environ.get("SOLAREDGE_MAX_DAYS_PER_REQUEST", "28"))
