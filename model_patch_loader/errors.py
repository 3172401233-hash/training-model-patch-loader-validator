"""Stable error types used by the loader and acceptance harness."""


class LoaderError(Exception):
    """Base class for all expected loader/validator failures."""

    code = "loader_error"


class ManifestError(LoaderError):
    """A manifest is malformed, tampered with, or not internally coherent."""

    code = "manifest_error"


class PointerError(LoaderError):
    """The current pointer is missing, malformed, or points at bad data."""

    code = "pointer_error"


class ArtifactError(LoaderError):
    """A shard artifact has an invalid path, size, or digest."""

    code = "artifact_error"


class BundleIncompleteError(LoaderError):
    """A visible bundle does not contain a complete and verified shard set."""

    code = "bundle_incomplete"

    def __init__(self, message, issues=None):
        super().__init__(message)
        self.issues = list(issues or [])
