import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Common function to add modifiedDate
def add_modified_date(df):
    return df.withColumn("modifiedDate", current_timestamp())

@dlt.table(
    name="stage_bookings"
)
def stage_bookings():
    return (spark.readStream.format("delta")
            .load("/Volumes/workspace/bronze/bronzevolume/bookings/data"))

@dlt.view(
    name="trans_bookings"
)
def trans_bookings():
    df = dlt.read("stage_bookings")
    df = (df.withColumn("amount", col("amount").cast(DoubleType()))
            .withColumn("booking_date", to_date(col("booking_date")))
            .drop("_rescued_data"))
    df = add_modified_date(df)  # Use common function
    return df

@dlt.table(
    name="silver_bookings"
)
def silver_bookings():
    df = dlt.read("trans_bookings")
    if "_rescued_data" in df.columns:
        df = df.drop("_rescued_data")
    return df

@dlt.table(
    name="silver_flights"
)
def silver_flights():
    df = (spark.readStream.format("delta")
            .load("/Volumes/workspace/bronze/bronzevolume/flights/data")
            .drop("_rescued_data"))
    df = add_modified_date(df)  # Use common function
    return df

@dlt.table(
    name="silver_passengers"
)
def silver_passengers():
    df = (spark.readStream.format("delta")
            .load("/Volumes/workspace/bronze/bronzevolume/customers/data")
            .drop("_rescued_data"))
    df = add_modified_date(df)  # Use common function
    return df

@dlt.table(
    name="silver_airports"
)
def silver_airports():
    df = (spark.readStream.format("delta")
            .load("/Volumes/workspace/bronze/bronzevolume/airports/data")
            .drop("_rescued_data"))
    df = add_modified_date(df)  # Use common function
    return df

@dlt.table(
    name="silver_business"
)
def silver_business():
    bookings = dlt.readStream("silver_bookings")
    flights = dlt.readStream("silver_flights")
    passengers = dlt.readStream("silver_passengers")
    airports = dlt.readStream("silver_airports")

    # Drop _rescued_data from each table before joining
    for df in [bookings, flights, passengers, airports]:
        if "_rescued_data" in df.columns:
            df = df.drop("_rescued_data")
    
    # For business table, we need to handle duplicate column names
    # Option: Use the booking's modifiedDate as the primary one
    bookings_selected = bookings.drop("modifiedDate").withColumn("modifiedDate", current_timestamp())
    flights_selected = flights.select("flight_id")
    passengers_selected = passengers.select("passenger_id") 
    airports_selected = airports.select("airport_id")
    
    df = (bookings_selected
          .join(flights_selected, ["flight_id"], "inner")
          .join(passengers_selected, ["passenger_id"], "inner")
          .join(airports_selected, ["airport_id"], "inner"))
    
    return df