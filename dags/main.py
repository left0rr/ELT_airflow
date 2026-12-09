from airflow import DAG
import pendulum
from datetime import datetime, timedelta
from api.stats import (
    get_playlist_id,
    get_video_ids,
    get_video_details,
    save_data_to_json
)
#localtimezone
local_tz = pendulum.timezone("Africa/Tunis")

default_args = {
    "owner": "left0rr",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2026, 1, 1, tzinfo=local_tz),

}

with DAG(
    dag_id="youtube_data_pipeline",
    default_args=default_args,
    description="A DAG to fetch YouTube video details from a specific channel and save them to a JSON file.",
    schedule="0 18 * * *",  # Run daily at 18:00
    catchup=False,
) as dag:
    # Task 1: Get the playlist ID for the channel
    playlist_id = get_playlist_id()

    # Task 2: Get video IDs from the playlist
    video_ids = get_video_ids(playlist_id)

    # Task 3: Get video details for the retrieved video IDs
    video_details = get_video_details(video_ids)

    # Task 4: Save the video details to a JSON file
    save_data_to_json(video_details)


    #dependencies
