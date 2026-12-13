import requests, time, re, unicodedata, os
from bs4 import BeautifulSoup
from urllib.parse import quote_plus
from rapidfuzz import fuzz, process

from musiclibrary.paths import log_file
from musiclibrary.config import get_config
from musiclibrary.genres import (
	NullGenreProvider,
	RymscraperGenreProvider,
	ScraperApiGenreProvider,
	create_genre_provider,
)

_cfg = get_config()
db_name = _cfg.database_name
SCRAPERAPI_KEY = _cfg.scraperapi_key
USE_SCRAPER = _cfg.use_scraperapi


def get_genres_from_rym(rym_url, use_scraperapi=True):
	"""Legacy helper: fetch genres for one RYM URL via ScraperAPI provider."""
	provider = ScraperApiGenreProvider(SCRAPERAPI_KEY)
	if not use_scraperapi or not provider.available():
		return None
	return provider.fetch_genres("", "", urls=[rym_url])


def get_rym_genres(artist_name, album_name, network=None, retry_attempts=3, retry_delay=5):
	"""Legacy helper: fetch via rymscraper provider (``network`` arg ignored)."""
	provider = RymscraperGenreProvider(
		retry_attempts=retry_attempts, retry_delay=retry_delay
	)
	try:
		return provider.fetch_genres(artist_name, album_name)
	finally:
		provider.close()


# NOT CURRENTLY USED
def search_album_on_rym(artist, album_title):
	""" Searches for an album on RateYourMusic and returns its URL"""
	search_term = quote_plus(f"{artist} {album_title}")
	search_url = f"https://rateyourmusic.com/search?searchtype=l&searchterm={search_term}"
	response = requests.get(search_url)

	if response.status_code != 200:
		print(f"Error fetching search URL: {search_url}")
		return None

	soup = BeautifulSoup(response.content, "html.parser")
	search_result = soup.find("div", {"class": "disco_release"})
	if not search_result:
		print(f"Album not found: {artist} - {album_title}")
		return None

	album_page_url = search_result.find("a")["href"]
	return "https://rateyourmusic.com" + album_page_url

def update_rym_genres(conn, use_scraperapi=False, provider=None):
	"""Updates albums with genres via a :class:`genres.GenreProvider`.

	Skip-on-failure: provider errors leave genre empty and do not abort the
	rest of the update pipeline.
	"""
	try:
		_update_rym_genres_inner(
			conn, use_scraperapi=use_scraperapi, provider=provider
		)
	except Exception as e:
		print(f"RYM genre update skipped due to error: {e}")
		print("Continuing without new RYM genres.")


def _update_rym_genres_inner(conn, use_scraperapi=False, provider=None):
	from musiclibrary.db.core import ensure_genre_columns

	ensure_genre_columns(conn)
	cursor = conn.cursor()
	skipped_albums_file = log_file("skipped_albums.txt")
	skipped_albums = load_skipped_albums_list(skipped_albums_file)
	cursor.execute(
		"SELECT album_name, artist_name, release_type, album_id, num_tracks "
		"FROM albums WHERE genre_rym IS NULL OR genre_rym = ''"
	)
	albums = cursor.fetchall()
	if not albums:
		print("No albums missing genres; skipping genre update.")
		return

	owns_provider = provider is None
	if provider is None:
		provider = create_genre_provider(prefer_scraperapi=use_scraperapi)

	if isinstance(provider, NullGenreProvider) or not provider.available():
		print(
			f"Genre provider '{provider.name}' unavailable; "
			"leaving missing genres empty."
		)
		if owns_provider:
			provider.close()
		return

	# Gentle pacing for browser-based scraping only.
	rate_limit = provider.name == "rymscraper"
	x = 1
	try:
		for album in albums:
			album_name, artist_name, release_type, album_id, num_tracks = album

			if (artist_name, album_name) in skipped_albums:
				continue
			if album_name == '':
				continue

			if rate_limit and x % 4 == 0:
				time.sleep(15)
			x += 1

			rym_url_dashes, rym_url_underscores = generate_rym_url(
				conn, artist_name, album_name, release_type, album_id, num_tracks
			)

			try:
				genres = provider.fetch_genres(
					artist_name,
					album_name,
					urls=(rym_url_dashes, rym_url_underscores),
				)
			except Exception as e:
				print(f"Genre fetch error for {artist_name} - {album_name}: {e}")
				genres = None

			if genres:
				cursor.execute(
					"UPDATE albums SET genre_rym=?, genre=? "
					"WHERE album_name=? AND artist_name=?",
					(genres, genres, album_name, artist_name),
				)
				conn.commit()
				print(f"Updated genres for {artist_name} - {album_name}: {genres}")
			else:
				print(f"Couldn't fetch genres for {artist_name} - {album_name}; leaving empty.")
				skipped_albums.add((artist_name, album_name))
				save_skipped_albums_list(skipped_albums_file, skipped_albums)
	finally:
		if owns_provider:
			provider.close()


def generate_rym_url(conn, artist, album_title, release_type, album_id, num_tracks):
	""" Generates two RYM URLs for a given album (with dashes and underscores) """
	def format_name(name, replace_char="-"):
		return name.strip().replace(" ", replace_char).lower()

	cursor = conn.cursor()
	formatted_artist = clean_for_rym_url(format_name(artist))

	release_type_mapping = {"album": "album", "ep": "ep", "single": "single"}

	if release_type is None or release_type == 'Single' or release_type == 'N/A':
		if num_tracks is None:
			new_release_type = "Album"
		elif num_tracks > 3:
			new_release_type = "Album"
		else:
			new_release_type = "Single"

		if new_release_type != release_type:
			cursor.execute("UPDATE albums SET release_type = ? WHERE album_id = ?", (new_release_type, album_id))
			conn.commit()
			print(f"Corrected release type for album {album_id}: {new_release_type}")

		release_type = new_release_type

	formatted_release_type = release_type_mapping.get(release_type.lower() if release_type else None, "album")

	# First attempt with dashes
	formatted_album_dashes = clean_for_rym_url(format_name(remove_special_editions(album_title), replace_char="-"))
	rym_url_dashes = f"https://rateyourmusic.com/release/{formatted_release_type}/{formatted_artist}/{formatted_album_dashes}/"

	# Second attempt with underscores
	formatted_album_underscores = clean_for_rym_url(format_name(remove_special_editions(album_title), replace_char="_"))
	rym_url_underscores = f"https://rateyourmusic.com/release/{formatted_release_type}/{formatted_artist}/{formatted_album_underscores}/"

	return rym_url_dashes, rym_url_underscores

def clean_for_rym_url(text):
	""" Normalizes and cleans up text for use in RYM URL generation"""
	replacements = [
		("!", ""),          # Remove exclamation marks
		("&", "and"),       # Replace '&' with 'and'
		(",", ""),          # Remove commas
		(":", ""),
		(";", ""),          
		("'", ""),          
		("...", "-"),         
		(".", ""),          
		(" - ", ""),
		("-", "-"), 
		("/ ", ""),           
		("/", "-"),          
		("?", ""),          
		("(", ""),          
		(")", ""),
		("#", "-")         
	]
	normalized_text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
	for old, new in replacements:
		normalized_text = normalized_text.replace(old, new)
	return normalized_text


def load_skipped_albums_list(file_name):
	if not os.path.isfile(file_name):
		return set()

	skipped_albums = set()
	try:
		with open(file_name, "r") as f:
			for line in f:
				parts = line.strip().split(" - ", 1)  # only split on the first dash
				if len(parts) == 2:
					skipped_albums.add(tuple(parts))
				else:
					print(f"Invalid entry in skipped_albums file: {line.strip()}")
	except FileNotFoundError:
		pass
	
	return skipped_albums

# Saves a list of skipped albums to a file
def save_skipped_albums_list(skipped_albums_file, skipped_albums):
	with open(skipped_albums_file, "w") as f:
		for artist_name, album_name in skipped_albums:
			f.write(f"{artist_name} - {album_name}\n")



def remove_special_editions(album_name):
	if album_name is None:
		return ""

	words = ['edition', 'anniversary', 'bonus', 'reissue', 'issue', 'deluxe', 'remaster', 'remastered', 'version']
	joined = '|'.join(words)
	pattern = (
		r'(\[.*(' + joined + r').*\]|\(.*(' + joined + r').*\)|\{.*('
		+ joined + r').*\})'
	)
	modified_album_name = re.sub(pattern, '', album_name, flags=re.IGNORECASE)

	return modified_album_name.strip()
