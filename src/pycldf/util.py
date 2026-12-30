"""
The mixed bag of utility functions and classes of the pycldf package ...
"""
import collections
import operator
import pathlib
import shutil
import urllib.parse
import urllib.request
from collections.abc import Callable, Generator, Hashable
from typing import TYPE_CHECKING, Any

from clldutils.path import git_describe
from csvw.metadata import Column, Link, Schema, Table, URITemplate, is_url

from pycldf.fileutil import PathType
from pycldf.urlutil import sanitize_url

if TYPE_CHECKING:
    from pycldf import Dataset  # pragma: no cover

__all__ = [
    'MD_SUFFIX',
    'DictTuple',
    'GitRepository',
    'iter_uritemplates',
    'pkg_path',
    'qname2url',
]

MD_SUFFIX = '-metadata.json'


class GitRepository:  # pylint: disable=too-few-public-methods
    """
    CLDF datasets are often created from data curated in git repositories. If this is the case, we
    exploit this to provide better provenance information in the dataset's metadata.
    """
    def __init__(self, url: str, clone: PathType | None = None, version: str | None = None, **dc):
        # We remove credentials from the URL immediately to make sure this isn't leaked into
        # CLDF metadata. Such credentials might be present in URLs read via gitpython from
        # remotes.
        self.url = sanitize_url(url)
        self.clone = clone
        self.version = version
        self.dc = dc

    def json_ld(self) -> collections.OrderedDict[str, Any]:
        """The repository described in JSON-LD."""
        res = collections.OrderedDict([
            ('rdf:about', self.url),
            ('rdf:type', 'prov:Entity'),
        ])
        if self.version:
            res['dc:created'] = self.version
        elif self.clone:
            res['dc:created'] = git_describe(self.clone)
        res.update({f'dc:{k}': self.dc[k] for k in sorted(self.dc)})
        return res


def iter_uritemplates(table: Table) -> Generator[tuple[Table | Schema | Column, str, URITemplate]]:
    """
    Generator of URITemplates specified in a table.

    Since URITemplates use column names as template variables, it is important to keep these in
    sync with the table schema, e.g. in case of renaming columns.
    """
    props = ['aboutUrl', 'valueUrl']
    for obj in [table, table.tableSchema, *table.tableSchema.columns]:
        assert isinstance(obj, (Table, Schema, Column))
        for prop in props:
            tmpl = getattr(obj, prop)
            if tmpl and isinstance(tmpl, URITemplate):
                yield obj, prop, tmpl


def pkg_path(*comps: str) -> pathlib.Path:
    """Returns a path within the pycldf package."""
    return pathlib.Path(__file__).resolve().parent.joinpath(*comps)


class DictTuple(tuple):
    """
    A `tuple` that acts like a `dict` when a `str` is passed to `__getitem__`.

    Since CLDF requires a unique `id` for each row in a component, and recommends identifier of
    type `str`, this class can be used to provide convenient access to items in an ordered
    collection of such objects.
    """
    def __new__(cls, items, **kw):  # type: ignore[override]
        return super().__new__(cls, tuple(items))

    def __init__(  # type: ignore[override]
            self,
            _,
            key: Callable[[Any], Hashable] = operator.attrgetter('id'),
            multi: bool = False):
        """
        If `key` does not return unique values for all items, you may pass `multi=True` to
        retrieve `list`s of matching items for `l[key]`.
        """
        self._d: dict[Hashable, list[int]] = collections.defaultdict(list)
        for i, o in enumerate(self):
            self._d[key(o)].append(i)
        self._multi = multi

    def __getitem__(self, item):
        if not isinstance(item, (int, slice)):
            if self._multi:
                return [self[i] for i in self._d[item]]
            return self[self._d[item][0]]
        return super().__getitem__(item)


def qname2url(qname: str) -> str | None:
    """
    Turns a qname of the form <prefix>:<localname> into a full HTTP URL if the prefix is known.
    """
    for prefix, uri in {
        'csvw': 'http://www.w3.org/ns/csvw#',
        'rdf': 'http://www.w3.org/1999/02/22-rdf-syntax-ns#',
        'rdfs': 'http://www.w3.org/2000/01/rdf-schema#',
        'xsd': 'http://www.w3.org/2001/XMLSchema#',
        'dc': 'http://purl.org/dc/terms/',
        'dcat': 'http://www.w3.org/ns/dcat#',
        'prov': 'http://www.w3.org/ns/prov#',
    }.items():
        if qname.startswith(prefix + ':'):
            return qname.replace(prefix + ':', uri)
    return None


def copy_dataset(  # noqa: C901
        ds: 'Dataset', dest: PathType, mdname: str | None = None) -> pathlib.Path:
    """
    Copy metadata, data and sources to files in `dest`.
    """
    from pycldf.media import MediaTable  # noqa: PLC0415

    dest = pathlib.Path(dest)
    dest.mkdir(parents=True, exist_ok=True)

    from_url = is_url(ds.tablegroup.base)
    ds = ds.__class__.from_metadata(ds.tablegroup.base if from_url else ds.tablegroup._fname)

    _getter = urllib.request.urlretrieve if from_url else shutil.copy

    def copy_file(source, target):
        if not from_url and not source.exists():
            _getter(source.with_name(source.name + '.zip'), target.with_name(target.name + '.zip'))
            if target.exists():
                target.unlink()  # The plain file would take precedence over the archive.
        else:
            _getter(source, target)

    try:
        copy_file(ds.bibpath, dest / ds.bibname)
        ds.properties['dc:source'] = ds.bibname
    except:  # pragma: no cover # noqa  pylint: disable=W0702
        # Sources are optional
        pass

    # Read media while table URLs still refer to their original locations.
    if 'MediaTable' in ds:
        for f in MediaTable(ds):
            if f.scheme == 'file' and f.local_path().exists():
                target = dest / urllib.parse.unquote(f.relpath)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(f.local_path(), target)

    for table in ds.tables:
        fname = table.url.resolve(table.base)
        name = pathlib.Path(urllib.parse.urlparse(fname).path).name if from_url else fname.name
        copy_file(fname, dest / name)
        table.url = Link(name)

        for fk in table.tableSchema.foreignKeys:
            fk.reference.resource = Link(pathlib.Path(fk.reference.resource.string).name)
    mdpath = dest.joinpath(
        mdname or (ds.tablegroup.base.split('/')[-1] if from_url
         else ds.tablegroup._fname.name))  # pylint: disable=W0212
    if from_url:
        del ds.tablegroup.at_props['base']  # pragma: no cover
    ds.write_metadata(fname=mdpath)
    return mdpath
