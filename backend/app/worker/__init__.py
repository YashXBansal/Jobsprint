"""Celery worker package for Phase 2.5.7.3.

The package marker is intentionally side-effect free; importing
``app.worker`` must not import Celery, database, service, or runtime modules.
"""
