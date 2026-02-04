import json
import os
import tempfile
import zipfile
import logging

import geopandas as gpd
from google.cloud import storage


logging.basicConfig(level=logging.INFO)

storage_client = storage.Client()


def gcs_trigger(event, context):
    """
    Triggered when a file is uploaded to GCS.
    Converts Shapefile ZIP to GeoJSON.
    """

    bucket_name = event["bucket"]
    file_name = event["name"]

    # Only process ZIP files
    if not file_name.lower().endswith(".zip"):
        logging.info(f"Skipping non-zip file: {file_name}")
        return

    logging.info(f"Processing file: {file_name}")

    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(file_name)

    with tempfile.TemporaryDirectory() as tmpdir:
        zip_path = os.path.join(tmpdir, "input.zip")

        # Download ZIP
        blob.download_to_filename(zip_path)
        logging.info("ZIP downloaded")

        # Extract ZIP
        with zipfile.ZipFile(zip_path, "r") as zip_ref:
            zip_ref.extractall(tmpdir)

        # Find .shp file
        shp_file = None
        for root, _, files in os.walk(tmpdir):
            for f in files:
                if f.lower().endswith(".shp"):
                    shp_file = os.path.join(root, f)
                    break

        if not shp_file:
            raise Exception("No .shp file found in ZIP")

        logging.info(f"Found shapefile: {shp_file}")

        # Read shapefile
        gdf = gpd.read_file(shp_file)

        if gdf.empty:
            raise Exception("Shapefile contains no features")

        # Convert to GeoJSON
        geojson_data = json.loads(gdf.to_json())

        geojson_filename = (
            os.path.splitext(os.path.basename(file_name))[0] + ".geojson"
        )

        geojson_path = os.path.join(tmpdir, geojson_filename)

        with open(geojson_path, "w") as f:
            json.dump(geojson_data, f)

        logging.info("GeoJSON conversion successful")

        # Upload GeoJSON back to GCS
        output_blob = bucket.blob(f"geojson/{geojson_filename}")
        output_blob.upload_from_filename(
            geojson_path, content_type="application/geo+json"
        )

        logging.info(
            f"GeoJSON uploaded to gs://{bucket_name}/geojson/{geojson_filename}"
        )
