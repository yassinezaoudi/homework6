# Каталог событий (Event Catalog) для системы управления проектами

## UserCreated
| Свойство | Значение |
|----------|----------|
| Название | `UserCreated` |
| Версия | 1 |
| Producer | API сервис (команда CreateUser) |
| Consumers | ReadModelUpdater, NotificationService, AnalyticsService |

**Payload:**
```json
{
  "user_id": 123,
  "login": "john_doe",
  "first_name": "John",
  "last_name": "Doe",
  "email": "john@example.com",
  "created_at": "2025-03-20T10:00:00Z"
}