import datetime

from boto3.dynamodb.types import TypeSerializer

_serializer = TypeSerializer()


# def bq_row_to_dynamo(row: bigquery.Row) -> dict:
def encode_for_dynamo(row: dict) -> dict:
    return {k: _value_to_dynamo(row[k]) for k in row.keys()}


# See https://boto3.amazonaws.com/v1/documentation/api/latest/reference/customizations/dynamodb.html#valid-dynamodb-types
def _value_to_dynamo(value):
    if isinstance(value, datetime.datetime) or isinstance(value, datetime.date):
        return {"S": value.isoformat()}
    if isinstance(value, float):
        return {"N": str(value)}
    return _serializer.serialize(value)
