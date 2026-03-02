"""REST API source for NYC taxi data using dlt."""

import dlt
import requests


@dlt.resource(name="taxi_rides", write_disposition="replace")
def taxi_pipeline(
    base_url: str = "https://us-central1-dlthub-analytics.cloudfunctions.net/data_engineering_zoomcamp_api"
):
    """Load NYC taxi data from paginated REST API.
    
    Fetches data from the /rides endpoint with pagination.
    Stops when an empty page is received (1,000 records per page).
    """
    page = 1
    while True:
        response = requests.get(f"{base_url}/rides", params={"page": page})
        response.raise_for_status()
        
        data = response.json()
        
        # Stop if empty page is returned
        if not data:
            break
        
        # Yield records from the current page
        yield from data
        
        page += 1


pipeline = dlt.pipeline(
    pipeline_name="taxi_pipeline",
    destination="duckdb",
    refresh="drop_sources",
    progress="log",
)


if __name__ == "__main__":
    load_info = pipeline.run(taxi_pipeline())
    print(load_info)  # noqa: T201
