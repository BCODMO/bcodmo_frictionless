import re
import copy
import os
import logging
import warnings
import collections

from kvfile import KVFile

from dataflows import Flow, PackageWrapper, update_resource
from dataflows.helpers.resource_matcher import ResourceMatcher

from bcodmo_frictionless.bcodmo_pipeline_processors.helper import (
    BlockingStepProgress,
    REDIS_PROGRESS_DRAINING_FLAG,
    FieldKeyError,
    check_fields_exist,
    field_not_found_message,
)


log = logging.getLogger(__name__)

# Number of entries the join's in-memory KVFile cache holds before it starts
# spilling to (and re-reading from) the on-disk SQLite/LevelDB store. The kvfile
# default is only 10,240, which is tiny: any join whose source has more distinct
# keys than this falls off a cliff into per-row SQLite queries + pickle
# (de)serialization, pegging a core while the pipeline appears stalled. Each
# cached entry is on the order of ~1KB, so the default below trades ~1GB of RAM
# (only if actually reached) for keeping the whole index in memory. Tune with
# the KVFILE_CACHE_SIZE env var.
KVFILE_CACHE_SIZE = int(os.environ.get("KVFILE_CACHE_SIZE", 1_000_000))


PROP_STREAMING = "dpp:streaming"


# DB Helper
class KeyCalc(object):

    def __init__(self, key_spec):
        if isinstance(key_spec, list):
            key_list = key_spec
            key_spec = ':'.join('{%s}' % key for key in key_spec)
        else:
            key_list = re.findall(r'\{(.*?)\}', key_spec)
        self.key_spec = key_spec
        self.key_list = key_list

    def field_names(self):
        # The field names the key reads, without format specs/conversions
        # ({depth:.2f}, {name!s}) and without the row-number placeholder {#}.
        names = []
        for key in self.key_list:
            name = re.split(r'[:!]', key, maxsplit=1)[0]
            if name != '#' and name not in names:
                names.append(name)
        return names

    def __call__(self, row, row_number):
        return self.key_spec.format(**{**row, '#': row_number})


# Aggregator helpers
def identity(x):
    return x


def median(values):
    if values is None:
        return None
    ll = len(values)
    mid = int(ll/2)
    values = sorted(values)
    if ll % 2 == 0:
        return (values[mid - 1] + values[mid])/2
    else:
        return values[mid]


def update_counter(curr, new):
    if new is None:
        return curr
    if curr is None:
        curr = collections.Counter()
    if isinstance(new, str):
        new = [new]
    if not isinstance(curr, collections.Counter):
        curr = collections.Counter(curr)
    curr.update(new)
    return curr


# Aggregators
Aggregator = collections.namedtuple('Aggregator',
                                    ['func', 'finaliser', 'dataType', 'copyProperties'])
AGGREGATORS = {
    'sum': Aggregator(lambda curr, new:
                      new + curr if curr is not None else new,
                      identity,
                      None,
                      False),
    'avg': Aggregator(lambda curr, new:
                      (curr[0] + 1, new + curr[1])
                      if curr is not None
                      else (1, new),
                      lambda value: value[1] / value[0],
                      None,
                      False),
    'median': Aggregator(lambda curr, new:
                         curr + [new] if curr is not None else [new],
                         median,
                         None,
                         True),
    'max': Aggregator(lambda curr, new:
                      max(new, curr) if curr is not None else new,
                      identity,
                      None,
                      False),
    'min': Aggregator(lambda curr, new:
                      min(new, curr) if curr is not None else new,
                      identity,
                      None,
                      False),
    'first': Aggregator(lambda curr, new:
                        curr if curr is not None else new,
                        identity,
                        None,
                        True),
    'last': Aggregator(lambda curr, new: new,
                       identity,
                       None,
                       True),
    'count': Aggregator(lambda curr, new:
                        curr+1 if curr is not None else 1,
                        identity,
                        'integer',
                        False),
    'any': Aggregator(lambda curr, new: new,
                      identity,
                      None,
                      True),
    'set': Aggregator(lambda curr, new:
                      curr.union({new}) if curr is not None else {new},
                      lambda value: list(value) if value is not None else [],
                      'array',
                      False),
    'array': Aggregator(lambda curr, new:
                        curr + [new] if curr is not None else [new],
                        lambda value: value if value is not None else [],
                        'array',
                        False),
    'counters': Aggregator(lambda curr, new:
                           update_counter(curr, new),
                           lambda value:
                           list(collections.Counter(value).most_common()) if value is not None else [],
                           'array',
                           False),
}


# Input helpers

def fix_fields(fields):
    for field in sorted(fields.keys()):
        spec = fields[field]
        if spec is None:
            fields[field] = spec = {}
        if 'name' not in spec:
            spec['name'] = field
        if 'aggregate' not in spec:
            spec['aggregate'] = 'first'
    return fields


def expand_fields(fields, schema_fields):
    if '*' in fields:
        existing_names = set(f['name'] for f in fields.values())
        spec = fields.pop('*')
        for sf in schema_fields:
            sf_name = sf['name']
            if sf_name not in existing_names:
                fields[sf_name] = copy.deepcopy(spec)
                fields[sf_name]['name'] = sf_name


def order_fields(fields, schema_fields):
    ordered_fields = collections.OrderedDict()
    for descriptor in schema_fields:
        name = descriptor['name']
        if name in fields:
            ordered_fields[name] = fields.pop(name)
    for name in sorted(fields.keys()):
        ordered_fields[name] = fields[name]
    return ordered_fields


def concatenator(resources, all_target_fields, field_mapping):
    for resource_ in resources:
        for row in resource_:
            processed = dict((k, '') for k in all_target_fields)
            values = [(field_mapping[k], v) for (k, v)
                    in row.items()
                    if k in field_mapping]
            assert len(values) > 0
            processed.update(dict(values))
            yield processed


def load_lazy_json(resources):
    # Source rows loaded from a checkpoint arrive as lazily-parsed json wrappers.
    # Unwrap them to their evaluated dicts as they stream, matching the behaviour
    # of the standard dataflows join wrapper.
    def func(package):
        matcher = ResourceMatcher(resources, package.pkg)
        yield package.pkg
        for rows in package:
            if matcher.match(rows.res.name):
                yield (
                    row.inner if hasattr(row, "inner") else row for row in rows
                )
            else:
                yield rows

    return func


def join_aux(source_name, source_key, source_delete,  # noqa: C901
             target_name, target_key, fields, full, mode, cache_id=None):

    deduplication = target_key is None
    fields = fix_fields(fields)
    source_key = KeyCalc(source_key)
    target_key = KeyCalc(target_key) if target_key is not None else target_key
    # We will store db keys as boolean flags:
    # - False -> inserted/not used
    # - True -> inserted/used
    db_keys_usage = KVFile(size=KVFILE_CACHE_SIZE)
    db = KVFile(size=KVFILE_CACHE_SIZE)

    # Mode of join operation
    if full is not None:
        warnings.warn(
            'For the `join` processor the `full=True` flag is deprecated. '
            'Please use the "mode" parameter instead.',
            UserWarning)
        mode = 'half-outer' if full else 'inner'
    assert mode in ['inner', 'half-outer', 'full-outer']

    # The index build and the dedup/full-outer scans that follow it are all
    # blocking phases of the same join, and share one progress entry. Created
    # lazily so building the flow doesn't register a badge for a join that
    # hasn't started running yet.
    progress_holder = {}

    def get_progress():
        if 'progress' not in progress_holder:
            progress_holder['progress'] = BlockingStepProgress(
                cache_id, source_name, 'join')
        return progress_holder['progress']

    # Indexes the source data
    def indexer(resource, finish=True):
        # Building the index for a join is a blocking step: the entire source
        # resource is drained into the KVFile before any target rows can flow
        # downstream. While that happens no other processor reports progress, so
        # we publish the number of rows indexed so far to redis. The front end
        # reads this to show the join "building up" (and that it's alive).
        #
        # This reports rows, NOT distinct keys. Keys only grow when a key is seen
        # for the first time, so joining millions of rows on a low-cardinality
        # key (a station, a cruise, a date) froze the reported number within
        # seconds and made a healthy build look like a hang.
        progress = get_progress()
        try:
            for row_number, row in enumerate(resource, start=1):
                key = source_key(row, row_number)
                try:
                    current = db.get(key)
                except KeyError:
                    current = {}
                for field, spec in fields.items():
                    name = spec['name']
                    curr = current.get(field)
                    agg = spec['aggregate']
                    if agg != 'count':
                        new = row.get(name)
                    else:
                        new = ''
                    if new is not None:
                        current[field] = AGGREGATORS[agg].func(curr, new)
                    elif field not in current:
                        current[field] = None
                if mode == 'full-outer':
                    current['__key__'] = [row.get(field) for field in source_key.key_list]
                db.set(key, current)
                db_keys_usage.set(key, False)
                progress.update(row_number)
                yield row
        finally:
            # In deduplication mode the caller keeps reporting through the scan
            # back out of the index, so it owns finish() instead.
            if finish:
                progress.finish()

    # Generates the joined data
    def process_target(resource):
        if deduplication:
            progress = get_progress()
            try:
                # just empty the iterable
                collections.deque(indexer(resource, finish=False), maxlen=0)
                # Reading the index back out is every bit as blocking as building
                # it was, and emits one row per distinct key - so on a dedup that
                # collapses millions of rows the dump's counter barely moves for
                # the whole scan. Keep reporting through it.
                progress.start_draining()
                scanned = 0
                for key, value in db.items():
                    scanned += 1
                    progress.update(scanned)
                    row = dict(
                        (f, None) for f in fields.keys()
                    )
                    row.update(dict(
                        (k, AGGREGATORS[fields[k]['aggregate']].finaliser(v))
                        for k, v in value.items()
                    ))
                    yield row
            finally:
                progress.finish()
        else:
            for row_number, row in enumerate(resource, start=1):
                key = target_key(row, row_number)
                try:
                    extra = create_extra_by_key(key)
                    db_keys_usage.set(key, True)
                except KeyError:
                    if mode == 'inner':
                        continue
                    extra = dict(
                        (k, row.get(k))
                        for k in fields.keys()
                    )
                row.update(extra)
                yield row
            if mode == 'full-outer':
                # Once the target is exhausted a full-outer join scans the whole
                # key index looking for keys the target never matched. Only the
                # unmatched ones are emitted, so on a join that matched well this
                # scan yields almost nothing and the dump's counter sits frozen
                # at its final value until it completes. Report the scan itself.
                scan_progress = BlockingStepProgress(
                    cache_id,
                    source_name,
                    'join',
                    flag=REDIS_PROGRESS_DRAINING_FLAG,
                )
                try:
                    scanned = 0
                    for key, value in db_keys_usage.items():
                        scanned += 1
                        scan_progress.update(scanned)
                        if value is False:
                            extra = create_extra_by_key(key)
                            yield extra
                finally:
                    scan_progress.finish()

    # Creates extra by key
    def create_extra_by_key(key):
        extra = db.get(key)
        key = extra.pop('__key__', None)
        extra = dict(
            (k, AGGREGATORS[fields[k]['aggregate']].finaliser(v))
            for k, v in extra.items()
            if k in fields
        )
        if key:
            for k, v in zip(target_key.key_list, key):
                extra[k] = v
        return extra

    # Yields the new resources
    def new_resource_iterator(resource_iterator):
        has_index = False
        for resource in resource_iterator:
            name = resource.res.name
            if name == source_name:
                has_index = True
                if source_delete:
                    # just empty the iterable
                    collections.deque(
                        indexer(resource, finish=not deduplication), maxlen=0)
                else:
                    yield indexer(resource, finish=not deduplication)
                if deduplication:
                    yield process_target(resource)
            elif name == target_name:
                assert has_index
                yield process_target(resource)
            else:
                yield resource

    # Updates / creates the target resource descriptor
    def process_target_resource(source_spec, resource):
        target_fields = \
            resource.setdefault('schema', {}).setdefault('fields', [])
        for name, spec in fields.items():
            agg = spec['aggregate']
            data_type = AGGREGATORS[agg].dataType
            copy_properties = AGGREGATORS[agg].copyProperties
            to_copy = {}
            if data_type is None:
                try:
                    source_field = \
                        next(filter(lambda f: f['name'] == spec['name'],
                                    source_spec['schema']['fields']))
                except StopIteration:
                    raise FieldKeyError(field_not_found_message(
                        spec['name'],
                        [f['name'] for f in source_spec['schema']['fields']],
                        source_spec['name'],
                        label='Join field',
                    ))
                if copy_properties:
                    to_copy = copy.deepcopy(source_field)
                data_type = source_field['type']
            try:
                existing_field = next(iter(filter(
                    lambda f: f['name'] == name,
                    target_fields)))
                assert existing_field['type'] == data_type, \
                    'Reusing %s but with different data types: %s != %s' % (name, existing_field['type'], data_type)
            except StopIteration:
                to_copy.update({
                    'name': name,
                    'type': data_type
                })
                target_fields.append(to_copy)
        return resource

    # Updates the datapackage descriptor based on parameters
    def process_datapackage(datapackage):

        new_resources = []
        source_spec = None

        resource_names = [resource['name'] for resource in datapackage['resources']]
        assert source_name in resource_names, \
            'Source resource ({}) not found package (target={}, found: {})'\
            .format(source_name, target_name, resource_names)
        assert target_name in resource_names, \
            'Target resource ({}) not found package (source={}, found: {})'\
            .format(target_name, source_name, resource_names)

        for resource in datapackage['resources']:

            if resource['name'] == source_name:
                nonlocal fields
                source_spec = resource
                check_fields_exist(
                    source_key.field_names(),
                    [f['name'] for f in resource.get('schema', {}).get('fields', [])],
                    source_name,
                    label='Join source key field',
                    exc=KeyError,
                )
                schema_fields = source_spec.get('schema', {}).get('fields', [])
                expand_fields(fields, schema_fields)
                fields = order_fields(fields, schema_fields)
                if not source_delete:
                    new_resources.append(resource)
                if deduplication:
                    resource = process_target_resource(
                        source_spec,
                        {
                            'name': target_name,
                            'path': os.path.join('data', target_name + '.csv')
                        })
                    new_resources.append(resource)

            elif resource['name'] == target_name:
                assert isinstance(source_spec, dict),\
                       'Source resource ({}) must appear before target resource ({}), found: {}'\
                       .format(source_name, target_name, resource_names)
                if target_key is not None:
                    check_fields_exist(
                        target_key.field_names(),
                        [f['name'] for f in resource.get('schema', {}).get('fields', [])],
                        target_name,
                        label='Join target key field',
                        exc=KeyError,
                    )
                resource = process_target_resource(source_spec, resource)
                new_resources.append(resource)

            else:
                new_resources.append(resource)

        datapackage['resources'] = new_resources

    def func(package: PackageWrapper):
        process_datapackage(package.pkg.descriptor)
        yield package.pkg
        yield from new_resource_iterator(package)
        db.close()
        db_keys_usage.close()

    return func


def join(source_name, source_key, target_name, target_key, fields={}, full=None, mode='full-outer', source_delete=True, cache_id=None):
    return join_aux(source_name, source_key, source_delete, target_name, target_key, fields, full, mode, cache_id=cache_id)


def flow(parameters):
    source = parameters["source"]
    target = parameters["target"]
    return Flow(
        load_lazy_json(source["name"]),
        join(
            source["name"],
            source["key"],
            target["name"],
            target["key"],
            parameters.get("fields", {}),
            parameters.get("full", None),
            parameters.get("mode", "full-outer"),
            source.get("delete", False),
            cache_id=parameters.get("cache_id"),
        ),
        update_resource(target["name"], **{PROP_STREAMING: True}),
    )
