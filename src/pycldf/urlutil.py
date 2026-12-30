"""
Functionality to manipulate URLs.
"""
import urllib.parse
from collections.abc import Callable
from typing import overload

__all__ = ['sanitize_url', 'update_url', 'url_without_fragment']
ParseResultModifierType = Callable[[urllib.parse.ParseResult], tuple[str, str, str, str, str]]


@overload
def update_url(url: None, updater: ParseResultModifierType) -> None: ...
@overload
def update_url(url: str | urllib.parse.ParseResult, updater: ParseResultModifierType) -> str: ...
@overload
def update_url(
        url: str | urllib.parse.ParseResult | None,
        updater: ParseResultModifierType,
) -> str | None: ...

def update_url(
        url: str | urllib.parse.ParseResult | None, updater: ParseResultModifierType) -> str | None:
    """Generic update function for URLs."""
    if url is None:
        return None
    if isinstance(url, str):
        url = urllib.parse.urlparse(url)
    return urllib.parse.urlunsplit(updater(url)) or None


def sanitize_url(url: str) -> str:
    """
    Removes auth credentials from a URL.
    """
    def fix(u):
        host = u.hostname
        if u.port:
            host += f':{u.port}'
        return (u.scheme, host, u.path, u.query, u.fragment)

    return update_url(url, fix)


def url_without_fragment(url: str | urllib.parse.ParseResult) -> str:
    """Removes fragment from URL."""
    return update_url(url, lambda u: (u.scheme, u.hostname or '', u.path, u.query, ''))
