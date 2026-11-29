import uuid as uuid_pkg

from fastapi import APIRouter, Depends
from starlette.requests import Request
from starlette.responses import StreamingResponse

from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.notification_stream import (
    NotificationEventStream,
)
from app.interface_adapters.inbound.http.schemas.notifications.notification import (
    NotificationFilter,
    NotificationRead,
    NotificationSettingsRead,
    NotificationSettingsUpdate,
    NotificationsResult,
)
from app.use_cases.notifications.inbox.messages import (
    ListNotifications,
    MarkAllNotificationsRead,
    MarkNotificationRead,
    ReadNotification,
)
from app.use_cases.notifications.inbox.preferences import (
    ChangeNotificationSettings,
    ReadNotificationSettings,
)
from app.use_cases.notifications.inbox.stream import SubscribeNotifications
from app.use_cases.notifications.shared.commands import (
    NotificationPreferencesChange,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.get("/settings", response_model=NotificationSettingsRead)
def get_settings(
    read_notification_settings: ReadNotificationSettings = Depends(
        HttpUseCase(ReadNotificationSettings)
    ),
):
    return NotificationSettingsRead.model_validate(
        read_notification_settings.execute(), from_attributes=True
    )


@router.patch("/settings", response_model=NotificationSettingsRead)
def update_settings(
    data: NotificationSettingsUpdate,
    change_notification_settings: ChangeNotificationSettings = Depends(
        HttpUseCase(ChangeNotificationSettings)
    ),
):
    return NotificationSettingsRead.model_validate(
        change_notification_settings.execute(
            NotificationPreferencesChange(**data.model_dump())
        ),
        from_attributes=True,
    )


@router.patch("/read", response_model=int)
def mark_all_read(
    mark_all_notifications_read: MarkAllNotificationsRead = Depends(
        HttpUseCase(MarkAllNotificationsRead)
    ),
):
    return mark_all_notifications_read.execute()


@router.get("/stream")
async def notifications_stream(
    request: Request,
    subscribe: SubscribeNotifications = Depends(
        HttpUseCase(SubscribeNotifications)
    ),
) -> StreamingResponse:
    return StreamingResponse(
        NotificationEventStream.render(request, subscribe.execute()),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("", response_model=NotificationsResult)
def get_notifications(
    filters: NotificationFilter = Depends(NotificationFilter),
    list_notifications: ListNotifications = Depends(
        HttpUseCase(ListNotifications)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, notifications = list_notifications.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return NotificationsResult(
        count=count,
        notifications=[
            NotificationRead.model_validate(notification, from_attributes=True)
            for notification in notifications
        ],
    )


@router.get("/{uuid}", response_model=NotificationRead)
def get_notification(
    uuid: uuid_pkg.UUID,
    read_notification: ReadNotification = Depends(
        HttpUseCase(ReadNotification)
    ),
):
    return NotificationRead.model_validate(
        read_notification.execute(uuid), from_attributes=True
    )


@router.patch("/{uuid}/read", response_model=NotificationRead)
def mark_read(
    uuid: uuid_pkg.UUID,
    mark_notification_read: MarkNotificationRead = Depends(
        HttpUseCase(MarkNotificationRead)
    ),
):
    return NotificationRead.model_validate(
        mark_notification_read.execute(uuid), from_attributes=True
    )
