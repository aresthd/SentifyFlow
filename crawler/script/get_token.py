import os
from pathlib import Path

from helpers import (
    load_catalog,
    setup_logging,
    load_credentials,
    decrypt_password,
    get_auth_token,
    save_auth_token
)


if __name__ == '__main__':
    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    WORKING_DIR = Path(__file__).resolve().parent.parent
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    
    catalog = 'get_token'
    config = load_catalog(CATALOG_FILE)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["filename"])

    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Load catalog {catalog}: {config[catalog]}')
    
    credentials = load_credentials(log, config['env']['env_path'])
    try:
        email = credentials['TWITTER_EMAIL']
        username = credentials['TWITTER_USERNAME']
        encrypted_password = credentials['TWITTER_PASSWORD_ENCRYPTED']
        encryption_key = credentials['TWITTER_ENCRYPTION_KEY']
    except KeyError as e:
        log.error(f"Missing credential key in .env file: {e}")
        exit(0)
        
    if email and username and encrypted_password and encryption_key:
        password = decrypt_password(log, encryption_key, encrypted_password)
        auth_token = get_auth_token(log, email, username, password)
        save_auth_token(log, config['env']['env_path'], auth_token)
    else:
        log.error('There was an empty credential in .env file!')
        exit(0)
    