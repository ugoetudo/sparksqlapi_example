# Spark SQL API Example - Semester Project 2026

Please see `MergeCrashData.scala` for the program's entry point.

Please see `odschema.scala` for the case classes used to define a schema for slivers of the OD data and the Crash data

Please see `GeoClean.scala` for some sample preprocessing logic applied to a location field in the crash data. This turns out to be critical for enabling a join between the OD data and the Crash data.

Note that I am using Spark Version 3.1.1. You can access documentation for the SQL API in that version of Spark [here](https://archive.apache.org/dist/spark/docs/3.1.1/sql-programming-guide.html).