# Databricks notebook source
# MAGIC %sql
# MAGIC select fact.ride_id, fact.base_fare, dim.region from uber.bronze.fact as fact
# MAGIC LEFT JOIN uber.bronze.dim_location as dim
# MAGIC ON fact.pickup_city_id = dim.pickup_city_id