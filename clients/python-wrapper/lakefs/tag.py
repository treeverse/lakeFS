"""
Module containing lakeFS tag implementation
"""

from __future__ import annotations
from typing import Optional, TYPE_CHECKING, overload

from typing_extensions import deprecated

from lakefs._decorators import renamed_parameters_overloaded

import lakefs_sdk

from lakefs.client import Client
from lakefs.exceptions import api_exception_handler, LakeFSException, ConflictException
from lakefs.models import split_body_kwargs
from lakefs.reference import Reference, ReferenceType
if TYPE_CHECKING:
    from lakefs.repository import Repository


class Tag(Reference):
    """
    Class representing a tag in lakeFS.
    """

    @overload
    def __init__(self, repo: Repository | str, tag_id: str, client: Optional[Client] = None) -> None: ...

    @overload
    @deprecated("repository_id is renamed to repo")
    def __init__(self, *, repository_id: str, tag_id: str, client: Optional[Client] = None) -> None: ...

    @renamed_parameters_overloaded(repository_id="repo")
    def __init__(self, repo: Repository | str, tag_id: str, client: Optional[Client] = None):
        super().__init__(repo, reference_id=tag_id, client=client)

    def create(self, source_ref: ReferenceType, exist_ok: Optional[bool] = False, **kwargs) -> Tag:
        """
        Create a tag from the given source_ref

        :param source_ref: The reference to create the tag on (either ID or Reference object)
        :param exist_ok: If True returns the existing Tag reference otherwise raises exception
        :param kwargs: Additional Keyword Arguments to send to the server
        :return: A lakeFS SDK Tag object
        :raise NotAuthorizedException: if user is not authorized to perform this operation
        :raise NotFoundException: if source_ref_id doesn't exist on the lakeFS server
        :raise ServerException: for any other errors.
        """
        source_ref_id = source_ref if isinstance(source_ref, str) else source_ref.id
        body, request = split_body_kwargs(lakefs_sdk.TagCreation, kwargs)
        tag_creation = lakefs_sdk.TagCreation(id=self.id, ref=source_ref_id, **body)

        def handle_conflict(e: LakeFSException):
            if not (isinstance(e, ConflictException) and exist_ok):
                return e
            return None

        with api_exception_handler(handle_conflict):
            self._client.sdk_client.tags_api.create_tag(self.repo_id, tag_creation, **request)

        return self

    def delete(self, **kwargs) -> None:
        """
        Delete the tag from the lakeFS server

        :param kwargs: Additional Keyword Arguments to send to the server
        :raise NotAuthorizedException: if user is not authorized to perform this operation
        :raise NotFoundException: if source_ref_id doesn't exist on the lakeFS server
        :raise ServerException: for any other errors
        """
        with api_exception_handler():
            self._client.sdk_client.tags_api.delete_tag(self.repo_id, self.id, **kwargs)
            self._commit = None
