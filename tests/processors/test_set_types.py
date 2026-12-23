import logging

for name in ["boto", "urllib3", "s3transfer", "boto3", "botocore", "nose", "requests"]:
    logging.getLogger(name).setLevel(logging.CRITICAL)
logger = logging.getLogger(__name__)
import pytest
import boto3
import os
from dataflows import Flow
from dataflows.base import exceptions as dataflow_exceptions
from decimal import Decimal
from moto import mock_aws
from tabulator.exceptions import IOError as TabulatorIOError
import logging
import io
import csv
import hashlib
from moto.server import ThreadedMotoServer

from bcodmo_frictionless.bcodmo_pipeline_processors import *


TEST_DEV = os.environ.get("TEST_DEV", False) == "true"


@mock_aws
@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_set_types():
    os.environ["LAMINAR_S3_HOST"] = ""
    # create bucket and put objects
    conn = boto3.client("s3")
    conn.create_bucket(Bucket="testing_bucket")
    conn.create_bucket(Bucket="testing_dump_bucket")
    conn.upload_file("data/test.csv", "testing_bucket", "test.csv")

    flows = [
        load(
            {
                "from": "s3://testing_bucket/test.csv",
                "name": "res",
                "format": "csv",
                # "infer_strategy": "strings",
                # "cast_strategy": "strings",
            }
        ),
        set_types({"types": {"col4": {"type": "date", "format": "%m/%d/%y"}}}),
        dump_to_s3(
            {
                "prefix": "test",
                "force-format": True,
                "format": "csv",
                "save_pipeline_spec": True,
                "temporal_format_property": "outputFormat",
                "bucket_name": "testing_dump_bucket",
                "data_manager": "test",
            }
        ),
    ]

    rows, datapackage, _ = Flow(*flows).results()
    assert len(datapackage.resources) == 1
    assert datapackage.descriptor["count_of_rows"] == 4

    assert (
        datapackage.descriptor["resources"][0]["schema"]["fields"][3]["type"] == "date"
    )


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_set_types_derives_output_format():
    # A temporal type set with a `format` (and no outputFormat parameter)
    # should get outputFormat derived from format so the output matches the
    # input format.
    data = [
        {"dt": "2020-01-01 12:30:00"},
    ]
    flows = [
        data,
        set_types(
            {"types": {"dt": {"type": "datetime", "format": "%Y-%m-%d %H:%M:%S"}}}
        ),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    field = datapackage.descriptor["resources"][0]["schema"]["fields"][0]
    assert field["format"] == "%Y-%m-%d %H:%M:%S"
    assert field["outputFormat"] == "%Y-%m-%d %H:%M:%S"


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_set_types_ignores_output_format_parameter():
    # An outputFormat parameter is ignored; the output format always follows
    # format (laminar_web#1293).
    data = [
        {"dt": "2020-01-01 12:30:00"},
    ]
    flows = [
        data,
        set_types(
            {
                "types": {
                    "dt": {
                        "type": "datetime",
                        "format": "%Y-%m-%d %H:%M:%S",
                        "outputFormat": "%Y-%m-%dT%H:%M:%SZ",
                    }
                }
            }
        ),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    field = datapackage.descriptor["resources"][0]["schema"]["fields"][0]
    assert field["outputFormat"] == "%Y-%m-%d %H:%M:%S"


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_set_types_stale_output_format_does_not_add_seconds(tmp_path):
    # laminar_web#1293: a step generated with outputFormat "...:%SZ", whose
    # format was then edited to drop the seconds, wrote ":00" seconds.
    data = [{"dt": "2025-04-12T14:35Z"}, {"dt": "2025-04-13T03:47Z"}]
    flows = [
        data,
        set_types(
            {
                "types": {
                    "dt": {
                        "type": "datetime",
                        "format": "%Y-%m-%dT%H:%MZ",
                        "outputFormat": "%Y-%m-%dT%H:%M:%SZ",
                    }
                }
            }
        ),
        dump_to_path(
            {"out-path": str(tmp_path), "temporal_format_property": "outputFormat"}
        ),
    ]
    Flow(*flows).process()
    [path] = list(tmp_path.glob("**/*.csv"))
    with open(path) as f:
        values = [row["dt"] for row in csv.DictReader(f)]
    assert values == ["2025-04-12T14:35Z", "2025-04-13T03:47Z"]


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_set_types_nonexistent_field():
    data = [
        {"col1": "hello", "col2": "world"},
    ]
    flows = [
        data,
        set_types({"types": {"nonexistent": {"type": "number"}}}),
    ]
    with pytest.raises(Exception, match='Field "nonexistent" not found in resource'):
        Flow(*flows).results()


@pytest.mark.skipif(TEST_DEV, reason="test development")
def test_set_types_regex_default_is_literal():
    # regex defaults to False (aligned with the frontend): field names are matched
    # literally, so a name containing regex metacharacters like "(m)" matches the
    # actual field rather than being interpreted as a pattern (which would raise).
    data = [
        {"depth (m)": "5", "col2": "world"},
    ]
    flows = [
        data,
        set_types({"types": {"depth (m)": {"type": "number"}}}),
    ]
    rows, datapackage, _ = Flow(*flows).results()
    fields = datapackage.resources[0].schema.fields
    assert fields[0].name == "depth (m)"
    assert fields[0].type == "number"
    assert rows[0][0]["depth (m)"] == Decimal("5")
