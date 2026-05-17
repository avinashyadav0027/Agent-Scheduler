class CeleryNames:
    """Celery app, queue, and task names — no magic strings."""

    APP_NAME = "agent_scheduler"
    DEFAULT_QUEUE = "agents"

    RUN_AGENT_TASK = "agents.run_agent"
