<<<<<<< HEAD
# =============================================================================
# PURPOSE OF THE SCRIPT
# =============================================================================
# This script:
#   1. Connects to a Google Cloud Storage bucket (photons-mpa)
#   2. Downloads every .shp file or .zip file containing shapefiles
#   3. Converts shapefile features → GeoJSON-like NDJSON records
#      (geometry stored as string to avoid BigQuery nested array error)
#   4. Prints the first 5 features of each file (very useful for debugging)
#   5. Uploads the NDJSON to BigQuery in APPEND mode (safe to re-run)
#
# Main libraries used:
#   - fiona          → read shapefiles
#   - shapely        → validate & convert geometry
#   - google-cloud-storage & bigquery → GCS + BigQuery
# =============================================================================

import os
import json
import logging
import tempfile
import zipfile
import re
from pathlib import Path

# Google Cloud libraries
from google.cloud import storage, bigquery

# GIS / geometry libraries
import fiona
from shapely.geometry import mapping, shape
from fiona.errors import DriverError, FionaValueError

# ──────────────────────────────────────────────────────────────
# CONFIGURATION SECTION – change these values if needed
# ──────────────────────────────────────────────────────────────
BUCKET_NAME = "photons-mpa"               # GCS bucket name
BQ_PROJECT   = "photons-377606"           # Your Google Cloud project ID
BQ_DATASET   = "MPA_GIS"                  # BigQuery dataset name
BQ_LOCATION  = "asia-southeast1"          # Dataset location (region)

# Set up logging – shows timestamp + level + message
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ──────────────────────────────────────────────────────────────
# HELPER FUNCTIONS
# ──────────────────────────────────────────────────────────────

def sanitize_table_name(name: str) -> str:
    """
    Convert any filename (or path) into a valid BigQuery table name.
    Rules:
    - lowercase
    - only letters, numbers, underscores
    - no leading number
    - remove duplicate underscores
    """
    name = Path(name).stem.lower()                     # get filename without extension
    name = re.sub(r'[^a-z0-9_]', '_', name)            # replace invalid chars with _
    name = re.sub(r'_+', '_', name).strip('_')         # collapse multiple _ → one
    if not name or name[0].isdigit():                  # avoid starting with number
        name = f"t_{name}"
    return name


def make_serializable_properties(props: dict) -> dict:
    """
    Convert shapefile properties (from fiona) into types BigQuery likes.
    - Handles dates → ISO string
    - Handles bytes → UTF-8 string
    - Handles None / primitives directly
    - Converts everything else to string
    - If properties are completely empty → adds dummy field "_empty": null
      (prevents BigQuery error on empty struct)
    """
    if not props:
        return {"_empty": None}   # avoid empty struct error in BigQuery

    result = {}
    for k, v in props.items():
        try:
            if isinstance(v, bytes):
                result[k] = v.decode('utf-8', errors='replace')
            elif isinstance(v, (fiona.date_types.Date, fiona.date_types.DateTime)):
                result[k] = v.isoformat() if v else None
            elif v is None or isinstance(v, (int, float, str, bool)):
                result[k] = v
            else:
                result[k] = str(v)
        except Exception:
            result[k] = str(v)   # fallback – never crash on weird value
    return result


def shapefile_to_ndjson(shp_path: str, ndjson_path: str) -> int:
    """
    Core conversion function:
      - Opens a shapefile using fiona
      - Validates & converts each geometry
      - Serializes properties
      - Stores geometry as compact JSON string (required for BigQuery)
      - Writes one GeoJSON feature per line (NDJSON format)
      - Prints first 5 features for debugging/inspection
    Returns: number of features successfully written
    """
    features_written = 0
    printed = 0  # we only print first 5 records per file

    try:
        # Open shapefile – ignore bad records, use UTF-8 encoding
        with fiona.open(shp_path, 'r', ignore_errors=True, encoding='utf-8') as src:
            logging.info(f"Opened shapefile: {shp_path}")
            logging.info(f"  CRS: {src.crs}")
            logging.info(f"  Schema properties: {src.schema.get('properties', 'NO PROPERTIES')}")
            logging.info(f"  Feature count: {len(src)}")

            # Open output NDJSON file
            with open(ndjson_path, 'w', encoding='utf-8') as f:
                for idx, feature in enumerate(src):
                    try:
                        # Skip features without geometry
                        if feature.geometry is None:
                            continue

                        # Convert to shapely geometry & validate
                        geom_shapely = shape(feature.geometry)
                        if geom_shapely.is_empty or not geom_shapely.is_valid:
                            continue

                        # Convert geometry to compact GeoJSON string
                        # (BigQuery cannot load nested arrays directly)
                        geom_str = json.dumps(
                            mapping(geom_shapely),
                            separators=(',', ':'),   # compact = no spaces
                            ensure_ascii=False
                        )

                        # Clean & serialize properties
                        props = make_serializable_properties(feature.get('properties') or {})

                        # Final GeoJSON-like record
                        record = {
                            "type": "Feature",
                            "geometry": geom_str,      # string, not object
                            "properties": props
                        }

                        # ─── DEBUG PRINT: show first 5 features ───
                        if printed < 5:
                            print(f"\n=== Feature {idx} from {Path(shp_path).name} ===")
                            print(json.dumps(record, indent=2, ensure_ascii=False))
                            print("-" * 80)
                            printed += 1
                        # ────────────────────────────────────────

                        # Write to NDJSON (one line per feature)
                        json.dump(record, f, ensure_ascii=False, separators=(',', ':'))
                        f.write('\n')
                        features_written += 1

                    except Exception as e:
                        logging.warning(f"Feature {idx} skipped: {e}")
                        continue

    except (DriverError, FionaValueError, Exception) as e:
        logging.error(f"Cannot open shapefile {shp_path}: {e}")
        return 0

    logging.info(f"Wrote {features_written} features → {ndjson_path}")
    return features_written


def ensure_dataset_exists():
    """
    Create the BigQuery dataset if it doesn't already exist.
    """
    client = bigquery.Client(project=BQ_PROJECT)
    dataset_ref = bigquery.DatasetReference(BQ_PROJECT, BQ_DATASET)
    try:
        client.get_dataset(dataset_ref)  # exists → do nothing
    except Exception:
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = BQ_LOCATION
        client.create_dataset(dataset)
        logging.info(f"Created dataset {BQ_DATASET}")


def upload_ndjson_to_bigquery(ndjson_path: str, table_name: str):
    """
    Load NDJSON file into BigQuery.
    - Uses autodetect schema
    - Appends data (never overwrites)
    - Allows up to 50 bad records
    - Logs success or detailed error
    """
    client = bigquery.Client(project=BQ_PROJECT)
    table_id = f"{BQ_PROJECT}.{BQ_DATASET}.{table_name}"

    logging.info(f"Uploading (APPEND) → {table_id}")

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        autodetect=True,                        # automatically detect schema
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ignore_unknown_values=True,
        max_bad_records=50                      # tolerate some bad rows
    )

    with open(ndjson_path, "rb") as f:
        job = client.load_table_from_file(
            f,
            table_id,
            job_config=job_config,
            location=BQ_LOCATION
        )

    try:
        job.result()  # wait for job to finish
        logging.info(f"Upload OK → {job.output_rows:,} rows added to {table_id}")
    except Exception as e:
        logging.error(f"BigQuery failed: {e}")
        if job.errors:
            logging.error("Errors:\n" + json.dumps(job.errors, indent=2))
        raise


# ──────────────────────────────────────────────────────────────
# MAIN PROCESSING LOGIC – handles one GCS file at a time
# ──────────────────────────────────────────────────────────────

def process_blob(blob: storage.Blob):
    """
    Process one object from GCS (either .zip or .shp file).
    
    Steps:
    1. Download file to temporary folder
    2. If .zip → extract and find all .shp inside
    3. If .shp → process directly
    4. Convert each shapefile to NDJSON
    5. Upload NDJSON to BigQuery (append)
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        tmpdir_path = Path(tmpdir)
        local_path = tmpdir_path / Path(blob.name).name

        # Download file from GCS
        blob.download_to_filename(local_path)
        logging.info(f"Downloaded: {local_path}")

        files_to_process = []

        if local_path.suffix.lower() == '.zip':
            try:
                with zipfile.ZipFile(local_path, 'r') as zip_ref:
                    zip_ref.extractall(tmpdir_path)
                    # Find every .shp file inside the zip
                    for member in zip_ref.namelist():
                        full = tmpdir_path / member
                        if full.suffix.lower() == '.shp':
                            files_to_process.append(str(full))
            except Exception as e:
                logging.error(f"ZIP extraction failed {blob.name}: {e}")
                return
        elif local_path.suffix.lower() == '.shp':
            files_to_process.append(str(local_path))
        else:
            logging.info(f"Skip: {local_path.name} (not .zip or .shp)")
            return

        # Process every shapefile we found
        for shp_file in files_to_process:
            ndjson_file = f"{shp_file}.ndjson"
            table_name = sanitize_table_name(shp_file)

            count = shapefile_to_ndjson(shp_file, ndjson_file)
            if count > 0:
                upload_ndjson_to_bigquery(ndjson_file, table_name)
            else:
                logging.info(f"No valid features → skip {table_name}")


# ──────────────────────────────────────────────────────────────
# MAIN ENTRY POINT
# ──────────────────────────────────────────────────────────────

def main():
    """
    Script entry point.
    
    Flow:
    1. Make sure BigQuery dataset exists
    2. List all objects in the GCS bucket
    3. Process each blob (file) one by one
    4. Log completion
    """
    ensure_dataset_exists()

    storage_client = storage.Client(project=BQ_PROJECT)
    bucket = storage_client.bucket(BUCKET_NAME)

    logging.info(f"Listing blobs in gs://{BUCKET_NAME}")
    blobs = list(bucket.list_blobs())

    if not blobs:
        logging.warning("Bucket is empty")
        return

    for blob in blobs:
        try:
            process_blob(blob)
        except Exception as e:
            logging.error(f"Blob {blob.name} failed: {e}", exc_info=True)

    logging.info("=== FINISHED ALL PROCESSING ===")


if __name__ == "__main__":
    main()
=======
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
>>>>>>> 554d64f39386bc99b3957d2726fef3bae7843442
