from dataclasses import replace

import pytest

from room_analytics.config import from_dict
from room_analytics.discovery import discover_rooms
from room_analytics.transport import ApiError


def settings(selection='all'):
    return from_dict({'start': '2026-12-01', 'end': '2027-01-01', 'org_id': '123',
                      'room_selection': selection,
                      'rooms': [{'email': 'manual@example.com', 'name': 'Ручная'}]})


class Directory:
    def __init__(self, value, offices=None):
        self.value, self.calls = value, 0
        self.office_value, self.office_calls = offices if offices is not None else [], 0

    def rooms(self):
        self.calls += 1
        if isinstance(self.value, Exception):
            raise self.value
        return self.value

    def offices(self):
        self.office_calls += 1
        if isinstance(self.office_value, Exception):
            raise self.office_value
        return self.office_value


def room(**kwargs):
    return {'id': '11111111-1111-4111-8111-111111111111',
            'email': 'room@example.com', 'name': 'Переговорка', **kwargs}


def test_selected_mode_keeps_manual_rooms_and_does_not_read_catalog():
    config = settings('selected')
    config = replace(config, rooms=(replace(config.rooms[0], office_id='office', office_name='Ручной офис'),))
    directory = Directory(AssertionError('catalog not expected'))
    assert discover_rooms(config, directory) is config
    assert directory.calls == 0


def test_all_mode_keeps_real_addresses_names_ids_and_unbookable_history():
    config = settings()
    directory = Directory([
        room(email='b@example.com', default_email='b@alias.org', can_book=False,
             emails=[{'email': 'b-secondary@example.com'}, {'email': 'b@example.com'}]),
        room(id='22222222-2222-4222-8222-222222222222', email='a@example.com', name='A')])
    result = discover_rooms(config, directory)
    assert result is not config
    assert config.rooms[0].email == 'manual@example.com'
    assert result.collection == config.collection
    assert result.room_selection == 'all'
    assert [r.email for r in result.rooms] == ['a@example.com', 'b@example.com']
    assert result.rooms[1].name == 'Переговорка'
    assert result.rooms[1].room_id == '11111111-1111-4111-8111-111111111111'
    assert result.rooms[1].aliases == ('b-secondary@example.com', 'b@alias.org')
    assert directory.calls == 1


def test_all_mode_uses_actual_default_email_if_primary_is_absent():
    result = discover_rooms(settings(), Directory([room(email=None, default_email='default@example.com')]))
    assert result.rooms[0].email == 'default@example.com'


@pytest.mark.parametrize('status', [401, 403])
def test_all_mode_requires_directory_catalog_instead_of_user_visible_fallback(status):
    directory = Directory(ApiError(status, 'forbidden'))
    with pytest.raises(ApiError, match='directory:read_rooms') as error:
        discover_rooms(settings(), directory)
    assert error.value.status == status
    assert error.value.operation == 'directory_rooms'
    assert directory.calls == 1


@pytest.mark.parametrize('items,match', [
    ([], 'ни одной'),
    ([room(email='', default_email='')], 'email'),
    ([room(email='invalid')], 'email'),
    ([room(name='')], 'name/id'),
    ([room(id='')], 'name/id'),
    ([room(emails={})], 'алиасы'),
    ([room(emails=[{}])], 'email'),
    ([room(), room(email='other@example.com')], 'пересекаются'),
    ([room(), room(id='another', email='other@example.com',
                  emails=[{'email': 'ROOM@example.com'}])], 'пересекаются'),
])
def test_all_mode_fails_on_incomplete_or_ambiguous_catalog(items, match):
    with pytest.raises(ApiError, match=match):
        discover_rooms(settings(), Directory(items))


def test_all_mode_preserves_catalog_error_without_silent_empty_report():
    with pytest.raises(ApiError, match='неполная'):
        discover_rooms(settings(), Directory(ApiError(None, 'Выборка неполная')))


def test_all_rooms_join_office_names_and_keep_inactive_offices_for_history():
    directory = Directory([
        room(email='b@example.com', office_id='office-1'),
        room(id='room-2', email='a@example.com', office_id='office-2'),
    ], offices=[{'id': 'office-1', 'name': 'Москва', 'is_active': False},
                {'id': 'office-2', 'name': 'Санкт-Петербург'}])
    result = discover_rooms(settings(), directory)
    assert [(r.email, r.office_id, r.office_name) for r in result.rooms] == [
        ('a@example.com', 'office-2', 'Санкт-Петербург'),
        ('b@example.com', 'office-1', 'Москва')]
    assert directory.calls == directory.office_calls == 1
    assert not getattr(directory, 'discovery_warnings', [])


def test_all_rooms_without_office_ids_skip_office_catalog():
    directory = Directory([room()], offices=AssertionError('offices should not be requested'))
    result = discover_rooms(settings(), directory)
    assert result.rooms[0].office_id == result.rooms[0].office_name == ''
    assert directory.calls == 1
    assert directory.office_calls == 0
    assert directory.discovery_warnings[0]['stage'] == 'office_lookup'


@pytest.mark.parametrize('status', [403, 429, 500])
def test_office_permission_or_server_errors_do_not_block_room_collection(status):
    directory = Directory([room(office_id='office-1')], offices=ApiError(status, 'secret-server-body'))
    result = discover_rooms(settings(), directory)
    assert result.rooms[0].office_id == 'office-1'
    assert result.rooms[0].office_name == ''
    assert result.rooms[0].room_id == room()['id']
    assert directory.discovery_warnings[0]['status'] == status
    assert 'directory:read_offices' in directory.discovery_warnings[0]['message']
    assert 'secret-server-body' not in str(directory.discovery_warnings)


def test_selected_mode_enriches_offices_by_alias_without_changing_user_selection():
    config = settings('selected')
    configured_room = replace(config.rooms[0], aliases=('alias@example.com',))
    config = replace(config, rooms=(configured_room,))
    directory = Directory([
        room(email='canonical@example.com', emails=[{'email': 'alias@example.com'}], office_id='office-1'),
        room(id='unselected-room', email='not-selected@example.com', office_id='office-2'),
    ], offices=[{'id': 'office-1', 'name': 'Название офиса'}, {'id': 'office-2', 'name': 'Другой'}])
    result = discover_rooms(config, directory)
    assert len(result.rooms) == 1
    assert replace(result.rooms[0], office_id='', office_name='') == configured_room
    assert result.rooms[0].office_id == 'office-1'
    assert result.rooms[0].office_name == 'Название офиса'
    assert directory.calls == directory.office_calls == 1


def test_selected_room_can_match_id_without_email_and_preserves_manual_office_name():
    config = settings('selected')
    config = replace(config, rooms=(replace(config.rooms[0], room_id='known-room', office_name='Свое название'),))
    directory = Directory([{'id': 'known-room', 'office_id': 'office-1'}])
    result = discover_rooms(config, directory)
    assert result.rooms[0].office_id == 'office-1'
    assert result.rooms[0].office_name == 'Свое название'
    assert directory.office_calls == 0


def test_selected_office_lookup_failure_keeps_room_list():
    config = settings('selected')
    directory = Directory(ApiError(403, 'permission denied'))
    result = discover_rooms(config, directory)
    assert result is config
    assert directory.calls == 1
    assert directory.office_calls == 0
    assert directory.discovery_warnings[0]['status'] == 403


def test_selected_ambiguous_office_does_not_guess_by_name_or_choose_first_match():
    config = settings('selected')
    directory = Directory([
        room(email='manual@example.com', office_id='office-1'),
        room(id='another-room', email='other@example.com',
             emails=[{'email': 'manual@example.com'}], office_id='office-2')])
    result = discover_rooms(config, directory)
    assert result is config
    assert any('Неоднозначное' in warning['message'] for warning in directory.discovery_warnings)
    assert directory.office_calls == 0


def test_partial_directory_implementation_degrades_to_unknown_office():
    class MinimalDirectory:
        pass
    result = discover_rooms(settings('selected'), MinimalDirectory())
    assert result.rooms[0].office_id == result.rooms[0].office_name == ''
