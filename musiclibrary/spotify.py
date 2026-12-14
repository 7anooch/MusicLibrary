"""
Spotify helpers and :class:`SpotifyClient` (incl. playlist writes).
"""
from __future__ import annotations

import json
from typing import Any, Iterable, List, Optional, Sequence

import requests, spotipy, base64, webbrowser, sqlite3, schedule, time, pylast, re, random, math
import musicbrainzngs, discogs_client, requests.exceptions, urllib.parse, unicodedata, datetime, os
from spotipy.oauth2 import SpotifyClientCredentials
from urllib.parse import urlencode, urlparse, parse_qs
from urllib.parse import quote_plus
from requests.exceptions import ConnectTimeout
from pylast import PyLastError
from rapidfuzz import fuzz, process
from musiclibrary.paths import log_file
from musiclibrary.config import Config, get_config
from musiclibrary.db import insert_new_saved_albums

_cfg = get_config()
SPOTIFY_CLIENT_SECRET = _cfg.spotify_client_secret
SPOTIFY_CLIENT_ID = _cfg.spotify_client_id
SPOTIFY_REDIRECT_URI = _cfg.spotify_redirect_uri
SPOTIFY_SCOPE = _cfg.spotify_scope
db_name = _cfg.database_name


class SpotifyClient:
    """Façade for Spotify auth, library reads, and playlist writes."""

    def __init__(
        self,
        config: Optional[Config] = None,
        *,
        access_token: Optional[str] = None,
    ):
        self.config = config or get_config()
        self.access_token = access_token

    @classmethod
    def from_config(
        cls,
        config: Optional[Config] = None,
        **kwargs: Any,
    ) -> "SpotifyClient":
        return cls(config, **kwargs)

    @property
    def enabled(self) -> bool:
        return self.config.use_spotify

    @property
    def client_id(self) -> str:
        return self.config.spotify_client_id

    @property
    def client_secret(self) -> str:
        return self.config.spotify_client_secret

    @property
    def redirect_uri(self) -> str:
        return self.config.spotify_redirect_uri

    @property
    def scope(self) -> str:
        return self.config.spotify_scope

    def authorize(self, scope: Optional[str] = None) -> Optional[str]:
        token = get_spotify_access_token(
            self.client_id,
            self.client_secret,
            self.redirect_uri,
            scope or self.scope,
        )
        self.access_token = token
        return token

    def is_token_valid(self, token: Optional[str] = None) -> bool:
        return bool(is_spotify_token_valid(token or self.access_token))

    def fetch_saved_albums(
        self,
        access_token: Optional[str] = None,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> Any:
        return fetch_spotify_saved_albums(
            access_token or self.access_token,
            limit=limit,
            offset=offset,
        )

    def save_saved_albums_to_db(self, conn, access_token: Optional[str] = None) -> Any:
        return save_spotify_saved_albums_to_db(conn, access_token or self.access_token)

    def update_artist_and_album_urls(self, conn, access_token: Optional[str] = None) -> Any:
        return update_artist_and_album_urls(conn, access_token or self.access_token)

    def update_spotify_data(self, conn, access_token: Optional[str] = None) -> Any:
        return update_spotify_data(conn, access_token or self.access_token)

    def update_album_durations(self, conn) -> Any:
        return update_album_durations(conn)

    @staticmethod
    def url_to_uri(spotify_url: Optional[str]) -> Optional[str]:
        if not spotify_url:
            return None
        uri = url_to_uri(spotify_url)
        if not uri:
            return None
        if "?" in uri or "#" in uri:
            base, _, _rest = uri.partition("?")
            base, _, _rest = base.partition("#")
            return base
        return uri

    def _auth_headers(self, token: Optional[str] = None) -> dict:
        tok = token or self.access_token
        if not tok:
            raise ValueError("Spotify access token is required")
        return {
            "Authorization": f"Bearer {tok}",
            "Content-Type": "application/json",
        }

    def create_playlist(
        self,
        name: str,
        *,
        public: bool = True,
        collaborative: bool = False,
        description: str = "",
        access_token: Optional[str] = None,
    ) -> Optional[dict]:
        response = requests.post(
            "https://api.spotify.com/v1/me/playlists",
            headers=self._auth_headers(access_token),
            data=json.dumps(
                {
                    "name": name,
                    "public": public,
                    "collaborative": collaborative,
                    "description": description,
                }
            ),
            timeout=30,
        )
        if response.status_code == 201:
            return response.json()
        print(f"Spotify create_playlist failed: {response.status_code} {response.text[:200]}")
        return None

    def add_playlist_items(
        self,
        playlist_id: str,
        uris: Sequence[str],
        *,
        access_token: Optional[str] = None,
    ) -> bool:
        if not uris:
            return True
        response = requests.post(
            f"https://api.spotify.com/v1/playlists/{playlist_id}/items",
            headers=self._auth_headers(access_token),
            data=json.dumps({"uris": list(uris)}),
            timeout=30,
        )
        ok = response.status_code in (200, 201)
        if not ok:
            print(
                f"Spotify add_playlist_items failed: "
                f"{response.status_code} {response.text[:200]}"
            )
        return ok

    def get_album_tracks(
        self,
        album_id_or_uri: str,
        *,
        access_token: Optional[str] = None,
    ) -> List[str]:
        album_id = album_id_or_uri
        if album_id.startswith("spotify:album:"):
            album_id = album_id.split(":")[-1]
        elif "open.spotify.com/album/" in album_id:
            album_id = album_id.rstrip("/").split("/")[-1].split("?")[0]

        response = requests.get(
            f"https://api.spotify.com/v1/albums/{album_id}/tracks",
            headers=self._auth_headers(access_token),
            params={"limit": 50},
            timeout=30,
        )
        if response.status_code != 200:
            print(f"Spotify get_album_tracks failed: {response.status_code}")
            return []
        items = response.json().get("items") or []
        return [t["uri"] for t in items if t.get("uri")]


def _paste_redirect_url_for_code():
    """Fallback: user pastes the browser redirect URL."""
    response_url = input("Please paste the redirected URL here: ")
    query = urlparse(response_url).query
    response_params = parse_qs(query)
    if "code" not in response_params:
        raise RuntimeError("No authorization code in pasted URL")
    return response_params["code"][0]


def get_spotify_authorization_code(client_id, redirect_uri, scope, *, timeout=300):
    """
    Open the browser for Spotify login and capture the auth code.

    Prefers a one-shot local HTTP server on the redirect URI (no paste).
    Falls back to pasting the redirect URL if the port is busy or it times out.
    """
    from http.server import BaseHTTPRequestHandler, HTTPServer

    authorize_url = "https://accounts.spotify.com/authorize"
    params = {
        "client_id": client_id,
        "response_type": "code",
        "redirect_uri": redirect_uri,
        "scope": scope,
    }
    url = f"{authorize_url}?{urlencode(params)}"

    parsed = urlparse(redirect_uri)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 8080
    callback_path = parsed.path or "/callback"

    result = {"code": None, "error": None}
    done = {"flag": False}

    class CallbackHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            req = urlparse(self.path)
            if req.path.rstrip("/") != callback_path.rstrip("/"):
                self.send_response(404)
                self.end_headers()
                return
            q = parse_qs(req.query)
            if "error" in q:
                result["error"] = q["error"][0]
            if "code" in q:
                result["code"] = q["code"][0]
            body = (
                b"<html><body><h1>Spotify authorization complete.</h1>"
                b"<p>You can close this tab and return to the terminal.</p>"
                b"</body></html>"
            )
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            done["flag"] = True

        def log_message(self, format, *args):
            return

    try:
        server = HTTPServer((host, port), CallbackHandler)
    except OSError as err:
        print(
            f"Could not listen on {host}:{port} ({err}). "
            "Falling back to paste-the-URL."
        )
        webbrowser.open(url)
        return _paste_redirect_url_for_code()

    print(
        f"Opening browser for Spotify login.\n"
        f"Waiting up to {timeout}s for redirect to {redirect_uri} ..."
    )
    webbrowser.open(url)
    server.timeout = 1.0
    deadline = time.time() + timeout
    try:
        while not done["flag"] and time.time() < deadline:
            server.handle_request()
    finally:
        server.server_close()

    if result["code"]:
        print("Authorization code received via local callback.")
        return result["code"]
    if result["error"]:
        raise RuntimeError(f"Spotify authorization error: {result['error']}")

    print("Timed out waiting for local callback. Falling back to paste-the-URL.")
    return _paste_redirect_url_for_code()


def exchange_spotify_auth_code(client_id, client_secret, redirect_uri, code):
    """Exchange an auth code for access (+ refresh) tokens. Returns dict or None."""
    url = "https://accounts.spotify.com/api/token"
    auth_header = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    headers = {"Authorization": f"Basic {auth_header}"}
    data = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_uri,
    }
    try:
        response = requests.post(url, headers=headers, data=data, timeout=30)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        print(f"HTTP error occurred: {err}")
        return None
    except Exception as err:
        print(f"An error occurred: {err}")
        return None
    return response.json()


def refresh_spotify_access_token(client_id, client_secret, refresh_token):
    """Use a refresh token to get a new access token. Returns dict or None."""
    url = "https://accounts.spotify.com/api/token"
    auth_header = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    headers = {"Authorization": f"Basic {auth_header}"}
    data = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
    }
    try:
        response = requests.post(url, headers=headers, data=data, timeout=30)
        response.raise_for_status()
    except Exception as err:
        print(f"Spotify token refresh failed: {err}")
        return None
    return response.json()


def get_spotify_access_token(client_id, client_secret, redirect_uri, scope):
    """Interactive OAuth; returns access token (refresh is available via exchange helper)."""
    code = get_spotify_authorization_code(client_id, redirect_uri, scope)
    token_data = exchange_spotify_auth_code(
        client_id, client_secret, redirect_uri, code
    )
    if not token_data:
        return None
    return token_data.get("access_token")

# check
def fetch_spotify_saved_albums(access_token, limit=50, offset=0, retries=3, delay=5):
	""" Fetches saved albums from the user's Spotify account with retry logic and a delay between attempts """
	url = 'https://api.spotify.com/v1/me/albums'
	headers = {
		'Authorization': f'Bearer {access_token}'
	}
	params = {
		'limit': limit,
		'offset': offset
	}

	for attempt in range(retries):
		try:
			response = requests.get(url, headers=headers, params=params, timeout=10)
			data = response.json()
			return data
		except requests.exceptions.Timeout:
			if attempt < retries - 1:
				print(f"Request timed out. Retrying in {delay} seconds...")
				time.sleep(delay)
			else:
				raise

# check
def save_spotify_saved_albums_to_db(conn, access_token):
	""" Saves the user's saved albums from Spotify to the database"""
	cursor = conn.cursor()
	limit = 50
	offset = 0

	while True:
		albums_data = fetch_spotify_saved_albums(access_token, limit=limit, offset=offset)
		albums = albums_data['items']

		if not albums:
			break

		for album_item in albums:
			album = album_item['album']
			album_id = album['id']
			album_name = album['name']
			artist_name = album['artists'][0]['name']

			cursor.execute('''INSERT OR IGNORE INTO saved_albums (album_id, album_name, artist_name)
							  VALUES (?, ?, ?)''', (album_id, album_name, artist_name))

		offset += limit

	conn.commit()

# check
def get_recent_saved_albums(spotify_token, after_timestamp):
	""" Fetches recently saved albums from Spotify"""
	headers = {
		'Authorization': f'Bearer {spotify_token}'
	}
	params = {
		'limit': 50,
		'after': after_timestamp
	}
	response = requests.get('https://api.spotify.com/v1/me/albums', headers=headers, params=params)
	return response.json()

# check
def update_saved_albums(conn, recent_albums):
	""" Updates the saved_albums table with recent albums from Spotify"""
	cursor = conn.cursor()
	for item in recent_albums['items']:
		album = item['album']
		artist_name = album['artists'][0]['name']
		album_name = album['name']
		saved_timestamp = int(item['added_at'])

		# Insert/update artist and album information in the albums table
		# (Replace this with the appropriate function you have for inserting/updating the albums table)
		insert_or_update_album(conn, artist_name, album_name)

		# Insert/update saved album information in the saved_albums table
		cursor.execute('''INSERT OR IGNORE INTO saved_albums (artist_name, album_name, saved_timestamp)
						  VALUES (?, ?, ?)''',
					   (artist_name, album_name, saved_timestamp))
		conn.commit()

def parse_saved_albums(response_json):
	""" Extract artist and album names from Spotify response JSON"""
	albums = []
	for item in response_json['items']:
		album = item['album']
		artist_name = album['artists'][0]['name']
		album_name = album['name']
		albums.append((artist_name, album_name))
	return albums

# check
def search_spotify(query, query_type, spotify_token, max_retries=3, delay=2):
	""" Search Spotify with query and query_type using the given access token"""
	headers = {
		'Authorization': f'Bearer {spotify_token}'
	}
	params = {
		'q': query,
		'type': query_type,
		'limit': 1
	}
	
	retries = 0
	while retries < max_retries:
		try:
			response = requests.get('https://api.spotify.com/v1/search', headers=headers, params=params, timeout=10)
			return response.json()
		except (requests.exceptions.RequestException, requests.exceptions.Timeout) as e:
			print(f"Error: {e}. Retrying in {delay} seconds...")
			retries += 1
			time.sleep(delay)
	
	print(f"Failed to fetch data from Spotify for query: {query}. Max retries exceeded.")
	return None

def fetch_spotify_url(api_url, headers):
	retries = 5
	delay = 1

	for i in range(retries):
		try:
			response = requests.get(api_url, headers=headers)
			response.raise_for_status()
			return response.json()
		except (requests.exceptions.RequestException, Exception):
			if i < retries - 1:  # no delay on the last attempt
				time.sleep(delay)
			else:
				return None
	return None

def read_file(filename):
	try:
		with open(filename, 'r') as file:
			return file.read().splitlines()
	except FileNotFoundError:
		return []

def write_file(filename, data):
	with open(filename, 'w') as file:
		for line in data:
			file.write(f"{line}\n")

def update_artist_url(cursor, headers, artist_id, artist_name, missing_artists, x):
    artist_search_url = f'https://api.spotify.com/v1/search?q={urllib.parse.quote(artist_name)}&type=artist&limit=1'
    artist_data = fetch_spotify_url(artist_search_url, headers)

    if artist_data is not None:
        if x % 10 == 0:
            time.sleep(1)
        if 'artists' in artist_data and artist_data['artists']['items']:
            artist_spotify_url = artist_data['artists']['items'][0]['external_urls']['spotify']
            cursor.execute("UPDATE artists SET spotify_url=? WHERE artist_id=?", (artist_spotify_url, artist_id))
            print(f"Updated Spotify URL for artist {artist_name}: {artist_spotify_url}")
    else:
        print(f"Error fetching Spotify URL for artist {artist_name}: Max retries exceeded")
        missing_artists.append(artist_name)

def update_album_url(cursor, headers, album_id, artist_name, album_name, missing_albums, x):
    album_search_url = f'https://api.spotify.com/v1/search?q=album:{urllib.parse.quote(str(album_name))}%20artist:{urllib.parse.quote(str(artist_name))}&type=album&limit=1'
    album_data = fetch_spotify_url(album_search_url, headers)

    if album_data is not None:
        if x % 10 == 0:
            time.sleep(1)
        if 'albums' in album_data and album_data['albums']['items']:
            album_spotify_url = album_data['albums']['items'][0]['external_urls']['spotify']
            album_spotify_id = album_data['albums']['items'][0]['id']  # Extract Spotify ID
            cursor.execute("UPDATE albums SET spotify_url=?, spotify_id=? WHERE album_id=?", (album_spotify_url, album_spotify_id, album_id))
            print(f"Updated Spotify URL and ID for album {artist_name} - {album_name}: {album_spotify_url}, {album_spotify_id}")
    else:
        print(f"Error fetching Spotify URL for album {artist_name} - {album_name}: Max retries exceeded")
        missing_albums.append(album_name)

def update_artist_and_album_urls(conn, spotify_token):
    """ Updates artist and album Spotify URLs in the database"""
    cursor = conn.cursor()
    cursor.execute("SELECT artist_id, artist_name, spotify_url FROM artists WHERE spotify_url IS NULL")
    artists = cursor.fetchall()

    headers = {'Authorization': f'Bearer {spotify_token}'}

    missing_artists = read_file(log_file("missing_artists.txt"))
    missing_albums = read_file(log_file("missing_albums.txt"))

    for x, (artist_id, artist_name, _) in enumerate(artists):
        if artist_name in missing_artists:
            continue
        update_artist_url(cursor, headers, artist_id, artist_name, missing_artists, x)
        if x % 25 == 0:
            conn.commit()

    write_file(log_file("missing_artists.txt"), missing_artists)

    cursor.execute("SELECT album_id, artist_name, album_name, spotify_url FROM albums WHERE spotify_url IS NULL")
    albums = cursor.fetchall()

    for x, (album_id, artist_name, album_name, _) in enumerate(albums):
        if album_name in missing_albums:
            continue
        update_album_url(cursor, headers, album_id, artist_name, album_name, missing_albums, x)
        if x % 25 == 0:
            conn.commit()

    write_file(log_file("missing_albums.txt"), missing_albums)

    conn.commit()
    print("Updated artist and album URLs and IDs.")


def update_missing_album_data(conn, spotify_access_token):
	""" Updates missing album data (release year, cover art) from Spotify API """
	cursor = conn.cursor() # Get albums with missing release year or cover art
	cursor.execute("SELECT album_id, release_year, cover_art_url, spotify_url FROM albums WHERE release_year IS NULL OR cover_art_url IS NULL")
	albums_with_missing_data = cursor.fetchall()

	for album_id, release_year, cover_art_url, spotify_url in albums_with_missing_data:
		if not spotify_url:  # Skip if spotify_url is None
			continue

		# Extract Spotify album ID from the spotify_url
		spotify_album_id = spotify_url.split('/')[-1]

		# Fetch album info from Spotify API
		new_release_year, new_cover_art_url = get_album_info(spotify_access_token, spotify_album_id)

		# If either release year or cover art was missing and we found the new value, update the row
		if (release_year is None and new_release_year) or (cover_art_url is None and new_cover_art_url):
			cursor.execute(
				"UPDATE albums SET release_year = ?, cover_art_url = ? WHERE album_id = ?",
				(new_release_year or release_year, new_cover_art_url or cover_art_url, album_id)
			)

	conn.commit()

def get_album_info(spotify_access_token, spotify_album_id):
	""" Fetches album info (release year, cover art URL) from Spotify API"""
	url = f"https://api.spotify.com/v1/albums/{spotify_album_id}"
	headers = {"Authorization": f"Bearer {spotify_access_token}"}
	
	response = requests.get(url, headers=headers)
	
	if response.status_code == 200:
		data = response.json()
		release_year = data.get("release_date", "").split("-")[0] or None
		cover_art_url = data["images"][0]["url"] if data["images"] else None
		return release_year, cover_art_url
	else:
		print(f"Error fetching album info from Spotify API. Status code: {response.status_code}")
		return None, None


# NOT USED CURRENTLY
def url_to_uri(spotify_url):
	"""Converts Spotify open.spotify.com URL to a spotify: URI (desktop app)."""
	if spotify_url is None:
		return None
	text = str(spotify_url).strip()
	if text.startswith("spotify:"):
		return text.split("?")[0].split("#")[0]
	for prefix in (
		"https://open.spotify.com/album/",
		"http://open.spotify.com/album/",
		"https://open.spotify.com/intl-en/album/",
		"http://open.spotify.com/intl-en/album/",
	):
		if text.startswith(prefix):
			album_id = text[len(prefix):].split("?")[0].split("#")[0].split("/")[0]
			return f"spotify:album:{album_id}" if album_id else None
	if "/album/" in text:
		album_id = text.split("/album/")[-1].split("?")[0].split("#")[0].split("/")[0]
		return f"spotify:album:{album_id}" if album_id else None
	return None

def save_recent_saved_albums(conn, token, last_update):
	""" Saves recently saved albums from the Spotify API to the intermediate_results table."""
	response_json = get_recent_saved_albums(token, last_update)
	cursor = conn.cursor()
	cursor.execute("""
	INSERT OR REPLACE INTO intermediate_results (key, value)
	VALUES (?, ?)
	""", ("recent_saved_albums", json.dumps(response_json)))
	conn.commit()

def parse_and_insert_saved_albums(conn):
	""" Parses and inserts saved albums from Spotify API response"""
	cursor = conn.cursor()
	cursor.execute("SELECT value FROM intermediate_results WHERE key = ?", ("recent_saved_albums",))
	response_json = json.loads(cursor.fetchone()[0])
	new_saved_albums = parse_saved_albums(response_json)
	insert_new_saved_albums(conn, new_saved_albums)

def update_spotify_data(conn, spotify_token):
	cursor = conn.cursor()
	headers = {
		'Authorization': f'Bearer {spotify_token}'
	}

	x = 0
	missing_artists = []
	missing_albums = []

	try:
		with open(log_file("missing_artists_spotify_data.txt"), 'r') as file:
			missing_artists = file.read().splitlines()
	except:
		pass

	try:
		with open(log_file("missing_albums_spotify_data.txt"), 'r') as file:
			missing_albums = file.read().splitlines()
	except:
		pass

	missing_albums_counter = 0  # initialize counter for missing albums
	
	cursor.execute("SELECT artist_id, artist_name, spotify_url FROM artists WHERE spotify_url IS NULL")
	artists = cursor.fetchall()

	for artist_id, artist_name, artist_spotify_url in artists:
		headers = {
		'Authorization': f'Bearer {spotify_token}'
		}
		if artist_name in missing_artists:
			continue
		artist_search_url = f'https://api.spotify.com/v1/search?q={urllib.parse.quote(artist_name)}&type=artist&limit=1'
		if x % 4:
			time.sleep(2)
		try:
			artist_response = requests.get(artist_search_url, headers=headers)
			if artist_response.status_code != 200:
				print(f"Error fetching Spotify URL for artist {artist_name}: Status {artist_response.status_code}, {artist_response.text}")
				missing_artists.append(artist_name)
				continue
			artist_data = artist_response.json()

			if 'artists' in artist_data and artist_data['artists']['items']:
				artist_spotify_url = artist_data['artists']['items'][0]['external_urls']['spotify']
				cursor.execute("UPDATE artists SET spotify_url=? WHERE artist_id=?", (artist_spotify_url, artist_id))
				print(f"Updated Spotify URL for artist {artist_name}: {artist_spotify_url}")

			if x % 25:
				conn.commit()
		except Exception as e:
			print(f"Error fetching Spotify URL for artist {artist_name}: {e}")
			missing_artists.append(artist_name)
		x += 1    

	with open(log_file("missing_artists_spotify_data.txt"), 'w') as file:
		for artist in missing_artists:
			file.write(f"{artist}\n")

	cursor.execute("SELECT album_id, artist_name, album_name, spotify_url, spotify_id FROM albums WHERE spotify_url IS NULL OR release_year IS NULL OR cover_art_url IS NULL")
	albums = cursor.fetchall()

	for album_id, artist_name, album_name, album_spotify_url, album_spotify_id in albums:
		headers = {
		'Authorization': f'Bearer {spotify_token}'
		}
		if album_name in missing_albums:
			continue
		if album_spotify_id is not None:
			album_search_url = f'https://api.spotify.com/v1/albums/{album_spotify_id}'
		else:
			album_search_url = f'https://api.spotify.com/v1/search?q=album:{urllib.parse.quote(str(album_name))}%20artist:{urllib.parse.quote(str(artist_name))}&type=album&limit=1'
		
		if x % 3:
			time.sleep(1)
		try:
			album_response = requests.get(album_search_url, headers=headers)
			if album_response.status_code != 200:
				print(f"Error fetching Spotify data for album {album_name}: Status {album_response.status_code}, {album_response.text}")
				missing_albums.append(album_name)
				continue

			album_data = album_response.json()
			if 'id' in album_data:
				album_info = album_data
			elif 'albums' in album_data and album_data['albums']['items']:
				album_info = album_data['albums']['items'][0]
			elif 'album' in album_data:
				album_info = album_data['album']
			else:
				print(f"Unable to fetch Spotify data for album {album_name}.")
				missing_albums.append(album_name)
				missing_albums_counter += 1  # increment counter when an album is added
				# check if counter is a multiple of 10
				if missing_albums_counter % 10 == 0:
					with open(log_file("missing_albums_spotify_data.txt"), 'w') as file:
						for album in missing_albums:
							file.write(f"{album}\n")

				continue

			album_spotify_id = album_info['id']
			album_spotify_url = album_info['external_urls']['spotify']
			release_year = album_info['release_date'][:4]
			cover_art_url = album_info['images'][0]['url'] if album_info['images'] else None
			release_type = album_info['album_type']
			cursor.execute("UPDATE albums SET spotify_url = ?, release_year = ?, cover_art_url = ?, release_type = ?, spotify_id = ? WHERE album_id = ?", 
							(album_spotify_url, release_year, cover_art_url, release_type, album_spotify_id, album_id))
			print(f"Updated Spotify URL, release year, release type, and cover art URL for album {artist_name} - {album_name}: {album_spotify_url}, {release_year}, {cover_art_url}")

			if x % 25:
				conn.commit()
				
		except Exception as e:
			print(f"Error fetching Spotify data for album {artist_name} - {album_name}: {e}")
			missing_albums.append(album_name)
		x += 1 

	with open(log_file("missing_albums_spotify_data.txt"), 'w') as file:
		for album in missing_albums:
			file.write(f"{album}\n")

	conn.commit()
	print("Updated album data.")


def is_spotify_token_valid(access_token):
	headers = {
		'Authorization': f'Bearer {access_token}'
	}
	response = requests.get('https://api.spotify.com/v1/me', headers=headers)

	if response.status_code == 200:
		return print('True')
	else:
		return print('False')

def insert_new_saved_albums(conn, new_saved_albums):
	""" Insert new saved albums into saved_albums table """
	print(new_saved_albums[:5])
	cursor = conn.cursor()

	for album in new_saved_albums:
		artist_name, album_name = album
		
		# Check if the album already exists in the saved_albums table
		cursor.execute('''SELECT COUNT(*) FROM saved_albums
						  WHERE artist_name = ? AND album_name = ?''', (artist_name, album_name))
		album_exists = cursor.fetchone()[0]

		# If the album doesn't exist, insert it into the saved_albums table
		if not album_exists:
			cursor.execute('''INSERT INTO saved_albums (artist_name, album_name)
							  VALUES (?, ?)''', (artist_name, album_name))
			print(f"Inserted new saved album: {artist_name} - {album_name}")

	conn.commit()

def update_album_durations(conn):
	# Establish Spotify API client
	sp = spotipy.Spotify(auth_manager=SpotifyClientCredentials(client_id=SPOTIFY_CLIENT_ID,
															   client_secret=SPOTIFY_CLIENT_SECRET))
	cursor = conn.cursor()
	# Fetch all albums with release_length 0 or null
	cursor.execute("SELECT album_id, spotify_id FROM albums WHERE spotify_id IS NOT NULL AND release_length IS NULL OR release_length = 0")
	albums = cursor.fetchall()

	counter = 0

	for album in albums:
		album_id, spotify_id = album
		counter += 1
		
		if counter % 25 == 0:
			time.sleep(1)
			conn.commit()

		# If spotify_id is None, skip this iteration
		if spotify_id is None:
			print(f"Skipping album {album_id} due to missing Spotify ID")
			continue

		# Fetch the album from the Spotify API
		try:
			spotify_album = sp.album(spotify_id)
		except spotipy.exceptions.SpotifyException as e:
			print(f"Error fetching album {album_id} from Spotify: {e}")
			continue

		# Calculate total album duration
		total_duration_ms = sum(track['duration_ms'] for track in spotify_album['tracks']['items'])
		total_duration_min = math.floor(total_duration_ms / 60000)  # convert ms to min and round down

		# Update the album's duration in the database
		cursor.execute("UPDATE albums SET release_length = ? WHERE album_id = ?", (total_duration_min, album_id))
	
	# Commit the changes and close the connection
	conn.commit()

def update_spotify_ids(conn):
	cursor = conn.cursor()
	cursor.execute("SELECT album_id, spotify_url FROM albums WHERE spotify_url IS NOT NULL AND spotify_id IS NULL")
	rows = cursor.fetchall()

	for row in rows:
		album_id = row[0]
		spotify_url = row[1]
		spotify_id = re.search(r'(?<=album/)[^/]*$', spotify_url).group(0)

		cursor.execute("UPDATE albums SET spotify_id=? WHERE album_id=?", (spotify_id, album_id))
		print(f"Updated Spotify ID for album {album_id}: {spotify_id}")

	conn.commit()
	print("Updated Spotify IDs.")

