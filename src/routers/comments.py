from typing import Annotated, Literal

from fastapi import (
    APIRouter,
    Depends,
    HTTPException,
    Query,
    Request,
    Response,
    status,
)

from src.controllers.comments import CommentController
from src.models.schemas import (
    CommentCreate,
    CommentPatch,
    CommentReplace,
    CommentResponse,
)

router = APIRouter(
    prefix="/api/v1",
    tags=["comments"],
)

SortOrder = Literal["asc", "desc"]
PageLimit = Annotated[int, Query(ge=1, le=100)]


def get_controller(request: Request) -> CommentController:
    return request.app.state.controller


Controller = Annotated[CommentController, Depends(get_controller)]


def _telemetry_headers(controller: CommentController) -> dict[str, str]:
    headers: dict[str, str] = {}
    if controller.last_db_node is not None:
        headers["X-DB-Node"] = controller.last_db_node
    if controller.last_cache_status is not None:
        headers["X-Cache-Status"] = controller.last_cache_status
    return headers


def _attach_telemetry(response: Response, controller: CommentController) -> None:
    for key, value in _telemetry_headers(controller).items():
        response.headers[key] = value

# These endpoints are plain `def` on purpose: the controller does blocking work
# (threading.Lock, cache and DB calls), so FastAPI runs them in its threadpool
# instead of stalling the event loop.


@router.post(
    "/posts/{post_id}/comments",
    response_model=CommentResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_post_comment(
    post_id: int,
    payload: CommentCreate,
    response: Response,
    controller: Controller,
):
    comment = controller.create_comment(post_id=post_id, payload=payload)
    _attach_telemetry(response, controller)
    return comment


@router.get("/comments/{comment_id}", response_model=CommentResponse)
def get_single_comment(
    comment_id: int,
    response: Response,
    controller: Controller,
    strong_consistency: bool = False,
):
    comment = controller.get_comment(
        comment_id=comment_id, strong_consistency=strong_consistency
    )
    _attach_telemetry(response, controller)
    if comment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="comment not found", headers=_telemetry_headers(controller)
        )
    return comment


@router.get("/posts/{post_id}/comments", response_model=list[CommentResponse])
def list_post_comments(
    post_id: int,
    response: Response,
    controller: Controller,
    cursor_id: int | None = None,
    sort: SortOrder = "asc",
    limit: PageLimit = 20,
    strong_consistency: bool = False,
):
    # An unknown post yields an empty page, not a 404: the controller has no
    # post table to check against.
    comments = controller.get_post_comments(
        post_id=post_id,
        cursor_id=cursor_id,
        sort=sort,
        limit=limit,
        strong_consistency=strong_consistency,
    )
    _attach_telemetry(response, controller)
    return comments


@router.get("/comments", response_model=list[CommentResponse])
def list_all_comments(
    response: Response,
    controller: Controller,
    post_id: int | None = None,
    user_id: int | None = None,
    cursor_id: int | None = None,
    sort: SortOrder = "desc",
    limit: PageLimit = 20,
    strong_consistency: bool = False,
):
    comments = controller.query_comments(
        post_id=post_id,
        user_id=user_id,
        cursor_id=cursor_id,
        sort=sort,
        limit=limit,
        strong_consistency=strong_consistency,
    )
    _attach_telemetry(response, controller)
    return comments


@router.put("/comments/{comment_id}", response_model=CommentResponse)
def replace_single_comment(
    comment_id: int,
    payload: CommentReplace,
    response: Response,
    controller: Controller,
):
    comment = controller.replace_comment(comment_id=comment_id, payload=payload)
    _attach_telemetry(response, controller)
    if comment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="comment not found", headers=_telemetry_headers(controller)
        )
    return comment


@router.patch("/comments/{comment_id}", response_model=CommentResponse)
def patch_single_comment(
    comment_id: int,
    payload: CommentPatch,
    response: Response,
    controller: Controller,
):
    try:
        comment = controller.patch_comment(comment_id=comment_id, payload=payload)
    except ValueError as exc:
        # Raised when the patch touches a field outside ALLOWED_PATCH_FIELDS.
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc
    _attach_telemetry(response, controller)
    if comment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="comment not found", headers=_telemetry_headers(controller)
        )
    return comment


@router.delete("/comments/{comment_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_single_comment(
    comment_id: int,
    response: Response,
    controller: Controller,
):
    deleted = controller.delete_comment(comment_id=comment_id)
    _attach_telemetry(response, controller)
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="comment not found", headers=_telemetry_headers(controller)
        )


@router.post(
    "/comments/{comment_id}/replies",
    response_model=CommentResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_comment_reply(
    comment_id: int,
    payload: CommentCreate,
    response: Response,
    controller: Controller,
):
    reply = controller.create_reply(parent_comment_id=comment_id, payload=payload)
    _attach_telemetry(response, controller)
    if reply is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="comment not found", headers=_telemetry_headers(controller)
        )
    return reply


@router.get(
    "/comments/{comment_id}/replies",
    response_model=list[CommentResponse],
)
def list_comment_replies(
    comment_id: int,
    response: Response,
    controller: Controller,
    cursor_id: int | None = None,
    sort: SortOrder = "asc",
    limit: PageLimit = 20,
    strong_consistency: bool = False,
):
    replies = controller.get_replies(
        parent_comment_id=comment_id,
        cursor_id=cursor_id,
        sort=sort,
        limit=limit,
        strong_consistency=strong_consistency,
    )
    _attach_telemetry(response, controller)
    if replies is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="comment not found", headers=_telemetry_headers(controller)
        )
    return replies