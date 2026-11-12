# Limitations

- **Municipality borders.** Charging events of a municipality's vehicles are placed inside that municipality.
  Highway fast charging therefore concentrates on one location per municipality,
  which can be very large in big cities.
- **Synthetic locations.** Municipalities without a candidate of a use case get one synthetic location at the
  municipality centre (`is_synthetic_location`).
- **Households with a house.** The share of vehicles with a one-/two-family house is set per RegioStaR7 type in
  SimBEV; single municipalities can deviate from the local building stock.
- **One realisation.** The results are one random draw (the seed in the config), not an expected value.
- **Existing infrastructure.** BNetzA publishes only its current register. The 2024 scenario uses a snapshot of
  2024-12-01 from Zenodo; without it, the later buildout would count as already existing.
- **Multi-use at work** is only available through the Python API, not through the command line (see {doc}`method`).
- **Memory and time.** The largest cities need more than 100 GB for a single municipality; a nationwide run takes
  several days.
