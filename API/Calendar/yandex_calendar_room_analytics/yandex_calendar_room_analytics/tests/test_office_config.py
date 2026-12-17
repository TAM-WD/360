import pytest

from room_analytics.config import from_dict


def config(collection=None):
    return {'start': '2026-12-01', 'end': '2027-01-01',
            'rooms': [{'email': 'room@example.com', 'office_id': 'office-1', 'office_name': 'Москва'}],
            'collection': collection or {}}


def test_office_metadata_roundtrips_in_public_snapshot():
    settings = from_dict(config())
    public = settings.public()
    assert public['rooms'][0]['office_id'] == 'office-1'
    assert public['rooms'][0]['office_name'] == 'Москва'
    assert from_dict(public).rooms == settings.rooms


def test_old_snapshot_without_office_metadata_remains_supported():
    data = config()
    data['rooms'] = [{'email': 'room@example.com'}]
    settings = from_dict(data)
    assert settings.rooms[0].office_id == settings.rooms[0].office_name == ''


def test_rest_without_employee_scan_has_explicit_read_context():
    settings = from_dict(config({'backend': 'API_NO_EMPLOYESS', 'rest_user_uid': 123,
                                 'rest_user_email': ' READER@example.com '}))
    assert settings.collection.rest_user_uid == '123'
    assert settings.collection.rest_user_email == 'reader@example.com'


@pytest.mark.parametrize('fields', [
    {}, {'rest_user_uid': '123'}, {'rest_user_email': 'reader@example.com'},
    {'rest_user_uid': '', 'rest_user_email': 'reader@example.com'},
    {'rest_user_uid': 'abc', 'rest_user_email': 'reader@example.com'},
    {'rest_user_uid': '0', 'rest_user_email': 'reader@example.com'},
    {'rest_user_uid': -123, 'rest_user_email': 'reader@example.com'},
    {'rest_user_uid': True, 'rest_user_email': 'reader@example.com'},
    {'rest_user_uid': '123', 'rest_user_email': 'not-email'},
    {'rest_user_uid': '123', 'rest_user_email': 'reader@@example.com'},
    {'rest_user_uid': '123', 'rest_user_email': 'reader@example.com', 'user_emails': ['someone@example.com']},
])
def test_rest_without_employee_scan_rejects_missing_or_ambiguous_read_context(fields):
    with pytest.raises(ValueError):
        from_dict(config({'backend': 'API_NO_EMPLOYESS', **fields}))


@pytest.mark.parametrize('backend', ['API_FULL'])
def test_other_modes_keep_automatic_reader_selection(backend):
    settings = from_dict(config({'backend': backend}))
    assert settings.collection.rest_user_uid == settings.collection.rest_user_email == ''


@pytest.mark.parametrize('field,value', [('office_id', None), ('office_name', ['wrong-type'])])
def test_invalid_manual_office_metadata_is_not_silently_stringified(field, value):
    data = config()
    data['rooms'][0][field] = value
    with pytest.raises(ValueError, match='office_id и office_name'):
        from_dict(data)


@pytest.mark.parametrize('backend', ['hybrid', 'rest', 'rest_no_employee', 'caldav'])
def test_legacy_backend_names_are_not_live_modes(backend):
    with pytest.raises(ValueError, match='API_FULL и API_NO_EMPLOYESS'):
        from_dict(config({'backend': backend}))
