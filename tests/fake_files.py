from app.broker import FileUnavailable


class FakeFileBroker:
    """In-memory stand-in for the broker's file store."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def put_file(self, data: bytes) -> str:
        uri = f"bbmb://{len(self.files) + 1}"
        self.files[uri] = data
        return uri

    def get_file(self, uri: str) -> bytes:
        try:
            return self.files[uri]
        except KeyError as error:
            raise FileUnavailable(uri) from error

    def delete_file(self, uri: str) -> None:
        del self.files[uri]
