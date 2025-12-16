import logging

from fastapi import FastAPI
from faststream.redis import RedisBroker
from contextlib import asynccontextmanager

from taskiq.schedule_sources import LabelScheduleSource
from taskiq_faststream import BrokerWrapper, StreamScheduler

broker = RedisBroker()
ASYNC_TASK_CHANNEL = "async-task"
PERIODIC_TASK_CHANNEL = "periodic-task"
taskiq_broker = BrokerWrapper(broker)

logger = logging.getLogger(__name__)


@broker.subscriber(PERIODIC_TASK_CHANNEL)
async def periodic_task():
    print("!!! PERIODIC TASK !!!")


taskiq_broker.task(
    message={},
    channel=PERIODIC_TASK_CHANNEL,
    schedule=[{
        "cron": "* * * * *",
    }],
)
scheduler = StreamScheduler(
    broker=taskiq_broker,
    sources=[LabelScheduleSource(taskiq_broker)],
)


@asynccontextmanager
async def lifespan(app_: FastAPI):
    await broker.start()
    yield
    await broker.stop()


app = FastAPI(lifespan=lifespan)


@broker.subscriber(ASYNC_TASK_CHANNEL)
async def async_task():
    print("!!! ASYNC TASK !!!")


@app.post("/test")
async def test():
    await broker.publish(channel=ASYNC_TASK_CHANNEL)
