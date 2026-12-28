Edge-система управления промышленным оборудованием

Микросервисная платформа на базе Java 21, Spring Boot 3.4, Apache Kafka, PostgreSQL, Keycloak и Spring AI для автономной работы на промышленном ПК станка (on-premise).

Архитектура

Скрыть код
Скачать диаграмму в формате SVG
ASCII
    Мобильное приложение (Android)             Веб-админка
                 │                                  │
                 └───────────────┬──────────────────┘
                                 ▼
                    API Gateway (порт 8080)
                  Spring Cloud Gateway + Redis
                                 │
          ┌──────────────────────┼──────────────────────┐
          ▼                      ▼                      ▼
  user-service (8081)   program-service (8082)   ai-assistant-service (8083)
  - OAuth2 Resource     - CRUD REST API          - Spring AI (RAG)
  - Kafka Consumer      - Kafka Producer         - Ollama (локальная LLM)
  - PostgreSQL          - PostgreSQL             - PostgreSQL + pgvector
          │                      │                      │
          └──────────────────────┼──────────────────────┘
                                 ▼
                      Apache Kafka (порт 9092)
                   топики: program-events, ai-events
                                 ▲
                                 │
                        Keycloak IdP (8180)
Используйте код с осторожностью.
Все компоненты разворачиваются локально на промышленном контроллере под управлением Ubuntu 24.04 без зависимости от внешнего облака.

Обоснование edge-подхода (on-premise)

• Автономность: оборудование продолжает работать при обрывах связи в цеху.
• Минимальные задержки: команды оператора обрабатываются за миллисекунды без сетевого плеча до облака.
• Информационная безопасность: технологические карты, программы гибки и логи не покидают контур предприятия.
• Масштабируемость: разделение на микросервисы позволяет тиражировать решение на парк станков и подключать новые модули (например, диагностику на базе ИИ) без изменения ядра.

Сервисы и их зоны ответственности


1. API Gateway (8080)

• Единая точка входа на базе реактивного стека Spring WebFlux и Netty.
• Маршрутизация запросов: /api/users/** в user-service, /api/programs/** в program-service, /api/ai/** в ai-assistant-service.
• Ограничение частоты запросов (Rate Limiting) через Redis.

2. user-service (8081)

• Управление профилями операторов и ролевой моделью.
• Валидация JWT-токенов от Keycloak (OAuth 2.0 / OIDC).
• Асинхронный потребитель Kafka: читает события из брокерных топиков и фиксирует действия в таблице audit_log базы userdb.

3. program-service (8082)

• Управление технологическими программами гибки (CRUD REST API) в базе program_db.
• Публикация доменных событий (PROGRAM_CREATED, PROGRAM_UPDATED) в Kafka с партиционированием по идентификатору станка.

4. ai-assistant-service (8083) — RAG-диагностика [В разработке]

• Локальный ИИ-помощник оператора для поиска причин неисправностей и регламентов устранения по цифровым кодам ошибок станка.
• Индексация (ETL): техническая документация (PDF/TXT) разбивается на чанки через TokenTextSplitter и сохраняется в векторное хранилище pgvector.
• Поиск и ответ: через QuestionAnswerAdvisor и локальную модель в Ollama сервис находит нужный фрагмент мануала и формирует структурированный ответ без выхода в интернет.
• Аудит: факт диагностического запроса отправляется в Kafka для фиксации в журнале оператора.

Технологический стек

• Язык и фреймворки: Java 21 (Virtual Threads), Spring Boot 3.4, Spring Cloud Gateway, Spring Security (OAuth2 Resource Server), Spring Data JPA.
• ИИ и векторный поиск: Spring AI, Ollama (локальный инференс), PostgreSQL с расширением pgvector.
• Брокеры и хранилища: Apache Kafka (режим KRaft без Zookeeper), PostgreSQL 16, Redis.
• Безопасность и наблюдаемость: Keycloak, Spring Boot Actuator, Micrometer, Prometheus, Grafana.
• Инфраструктура и тесты: Docker, Bash, GitHub Actions, JUnit 5, Mockito, Testcontainers.

Репозитории проекта

• api_gateway_machine — корневая документация, инфраструктурные скрипты и конфигурация.
• api-gateway — шлюз маршрутизации на Spring Cloud Gateway.
• user_service_machine — сервис пользователей и аудита событий Kafka.
• program_service_machine — сервис управления программами гибки.

Локальный запуск и развёртывание


Вариант А: Разработка на Windows через Docker

1. Запустите Docker Desktop и поднимите инфраструктуру из корня проекта:bash
docker-compose up -d
Используйте код с осторожностью.
2. Создайте базу данных для сервиса программ:bash
docker exec -it microservices_postgres psql -U appuser -d userdb -c "CREATE DATABASE program_db;"
Используйте код с осторожностью.
3. Соберите и запустите сервисы через Maven (mvn spring-boot:run).

Вариант Б: Развёртывание на edge-узле (Ubuntu 24.04)

В репозитории подготовлен скрипт setup-all.sh, который автоматически устанавливает OpenJDK 21, PostgreSQL 16, Apache Kafka (KRaft) и Redis, создаёт базы данных и настраивает топики.

Проверка работы (Keycloak + API)

1. Получение токена доступа в Keycloak:bash
curl -X POST "http://localhost:8180/realms/realm/protocol/openid-connect/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=password" \
  -d "client_id=program-service" \
  -d "client_secret=<CLIENT_SECRET>" \
  -d "username=ermek" \
  -d "password=secret"
Используйте код с осторожностью.
2. Создание программы гибки через Gateway:bash
curl -X POST "http://localhost:8080/api/programs" \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{"name":"Profile-U","metalType":"Steel","thickness":2.0}'
Используйте код с осторожностью.

Архитектурные решения для HighLoad

• Java 21 Virtual Threads: обработка I/O-операций (БД, Kafka, вызовы LLM) в виртуальных потоках без блокировки потоков ОС; synchronized заменён на ReentrantLock во избежание pinning.
• Тюнинг HikariCP: размер пула соединений увеличен до 20 (maximum-pool-size: 20) с контролем утечек (leak-detection-threshold: 60000).
• Партиционирование Kafka: события распределяются по 3 партициям с ключом machineId, что сохраняет строгий порядок команд для конкретного станка и позволяет масштабировать консьюмеры.
• Тестирование: интеграционные тесты запускаются в изолированных контейнерах PostgreSQL через Testcontainers.

Roadmap

• [x] Базовая микросервисная архитектура (Gateway, User, Program)
• [x] Асинхронный обмен и аудит действий через Apache Kafka (KRaft)
• [x] Перевод аутентификации и авторизации на Keycloak (OAuth 2.0 / OIDC)
• [x] Тюнинг под нагрузку (Virtual Threads, HikariCP, партиции Kafka)
• [x] Интеграционные тесты на Testcontainers и мониторинг Actuator / Micrometer
• [ ] Интеграция ai-assistant-service (Spring AI + RAG + pgvector + Ollama)
