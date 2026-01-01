# Contributing to OTAP Platform

Thank you for your interest in contributing to the Open Telemetry & Analytics Platform!

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/your-username/otap-platform.git`
3. Create a feature branch: `git checkout -b feature/amazing-feature`
4. Make your changes
5. Run tests and linting
6. Commit with conventional commits
7. Push to your fork
8. Open a Pull Request

## Development Setup

See [DEVELOPMENT.md](docs/DEVELOPMENT.md) for detailed setup instructions.

## Code Style

### Python
- Follow PEP 8
- Use Black formatter (line length: 120)
- Use isort for imports
- Type hints required for public APIs

### Java
- Follow Google Java Style Guide
- Use Maven Checkstyle plugin
- Write JavaDoc for public methods

### SQL
- Use lowercase for keywords
- Indent with 4 spaces
- Use meaningful table/column aliases

## Testing

- Write unit tests for all new code
- Integration tests for API endpoints
- E2E tests for critical paths
- Aim for >80% code coverage

```bash
# Python tests
pytest tests/ --cov

# Java tests
mvn test
```

## Commit Messages

We use [Conventional Commits](https://www.conventionalcommits.org/):

```
feat: add anomaly detection to Flink job
fix: correct deduplication logic in silver layer
docs: update deployment guide
chore: upgrade Kafka to 3.6.0
```

## Pull Request Process

1. Update documentation if needed
2. Add tests for new features
3. Ensure CI passes
4. Request review from maintainers
5. Address review feedback
6. Squash commits before merge

## Questions?

Open an issue or reach out to maintainers.
