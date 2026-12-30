import argparse

import pytest

from pycldf.cli_util import *


@pytest.mark.parametrize(
    'string,expected',
    [
        ('1', 1),
        ('y', 1),
        ('F', 0),
    ]
)
def test_strtobool(string, expected):
    assert strtobool(string) == expected


def test_strtobool_err():
    with pytest.raises(ValueError):
        strtobool(None)


def test_UrlOrPathType(mocker):
    mocker.patch('pycldf.cli_util.http_head_status', mocker.Mock(return_value=200))
    url = 'http://example.com'
    assert UrlOrPathType()(url) == url

    mocker.patch('pycldf.cli_util.http_head_status', mocker.Mock(return_value=404))
    with pytest.raises(argparse.ArgumentTypeError):
        _ = UrlOrPathType()(url)
