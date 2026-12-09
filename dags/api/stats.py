import requests
import json
from datetime import datetime

from airflow.decorators import task
from airflow.models import Variable

# import os
# from dotenv import load_dotenv
# load_dotenv(dotenv_path="./.env")

API_KEY = Variable.get("API_KEY")
CHANNEL_HANDLE = Variable.get("CHANNEL_HANDLE")
# CHANNEL_HANDLE = "MrBeast"
maxResults=50
# function for playlistid
@task
def get_playlist_id():
    try :
        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLE}&key={API_KEY}"

        response = requests.get(url)

        response.raise_for_status()

        data = response.json()

        print(json.dumps(data, indent=4))

        channel_items = data['items'][0]

        channel_playlistId = channel_items['contentDetails']['relatedPlaylists']['uploads']

        print(channel_playlistId)

        return channel_playlistId

    except requests.exceptions.RequestException as e:
        raise e 
    



# ennum for videos ids in playlist

@task
def get_video_ids(playlistId):
    video_ids=[]
    pageToken = None
    base_url = f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={maxResults}&playlistId={playlistId}&key={API_KEY}"
    try: 
        while True:
            url = base_url
            if pageToken:
                url += f"&pageToken={pageToken}"

            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data['items']:
                video_ids.append(item['contentDetails']['videoId'])

            pageToken = data.get('nextPageToken')
            if not pageToken:
                break

        return video_ids
    except requests.exceptions.RequestException as e:
        raise e
# batching videos ids since youtube has max results per page
#getting video stats
@task
def get_video_details(video_ids) :
    videos_data= []

    def batch_video_ids(video_ids, batch_size):
        for i in range(0, len(video_ids), batch_size):
            yield video_ids[i:i + batch_size]


    try: 
            for batch in batch_video_ids(video_ids,maxResults):
                video_ids_str = ','.join(batch)
                url=f"https://youtube.googleapis.com/youtube/v3/videos?part=contentDetails&part=snippet&part=statistics&id={video_ids_str}&key={API_KEY}"
                response = requests.get(url)
                response.raise_for_status()
                data = response.json()

                for item in data.get('items', []):
                    video_id = item['id']
                    snippet = item['snippet']
                    contentDetails=item['contentDetails']
                    statistics=item['statistics']
                    video_details = {
                        'video_id': video_id,
                        'title': snippet['title'],
                        'publishedAt': snippet['publishedAt'],
                        'duration': contentDetails['duration'],
                        'viewCount': statistics.get('viewCount', 0),
                        'likeCount': statistics.get('likeCount', 0),
                        'commentCount': statistics.get('commentCount', 0)
                    }

                    videos_data.append(video_details)
            return videos_data
    except requests.exceptions.RequestException as e:
         raise e 
@task
def save_data_to_json(videos_data):
    import os

    output_dir = "/opt/airflow/data"
    os.makedirs(output_dir, exist_ok=True)

    filename = f"video_details_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    filepath = os.path.join(output_dir, filename)

    with open(filepath, 'w', encoding='utf-8') as json_outfile:
        json.dump(videos_data, json_outfile, ensure_ascii=False, indent=4)

    print(f"Successfully saved {len(videos_data)} videos.")
    print(f"File location: {filepath}")
    return filepath

    


if __name__ == "__main__":
    print('Fetching playlist ID for channel:', CHANNEL_HANDLE)
    playlistId=get_playlist_id()
    print('Fetching video IDs for playlist ID:', playlistId)
    video_ids = get_video_ids(playlistId)
    print(f"Found {len(video_ids)} videos")
    print(video_ids[:10])
    print('Fetching video details for video IDs')
    video_details = get_video_details(video_ids)
    print(video_details)
    save_data_to_json(video_details)