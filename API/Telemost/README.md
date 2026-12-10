# Описание
- [telemost_conference_count.py](https://github.com/TAM-WD/360/blob/main/API/Telemost/telemost_conference_count.py) - поиск по участникам/зрителям встреч и трансляций.
- [telemost_stats.py](https://github.com/TAM-WD/360/blob/main/API/Telemost/telemost_stats.py) - статистика встреч в Телемосте.
- [telemost_auto_summary](https://github.com/TAM-WD/360/tree/main/API/Telemost/telemost_auto_summary) - включение автоматического конспекта для встреч в Телемосте
- [export_chat_history.py](https://github.com/TAM-WD/360/blob/main/API/Telemost/export_chat_history.py) - выгрузка сообщений чата Телемоста и ответов в тредах в `results/chat_history_YYYYMMDD_HHMMSS.csv`. Вложения представлены метаданными, ответы идут под корневым сообщением. Для запуска установите зависимости из [requirements.txt](requirements.txt) и заполните `ADMIN_TOKEN` и `CHAT_URL_OR_ID` в локальном `.env` по [.env.example](.env.example). Токену нужен доступ к чату и право `telemost-api:chats.read`.
