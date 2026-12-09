from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
DISTANCE = ["0–<1", "1–<3", "3–<5", "5–<10", "10–<20", "20+"]
DURATION = ["0–<5", "5–<10", "10–<20", "20–<40", "40–<60", "60+"]
BLUE = "#146781"
YELLOW = "#ae6006"
INK = "#172a3a"


def plot(tables: Path, output: Path):
    output.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False,
                         "font.size": 10, "text.color": INK, "axes.labelcolor": INK})

    def read(name):
        return pd.read_csv(tables / f"{name}.csv")

    def finish(fig, name):
        fig.savefig(output / f"{name}.png", dpi=160, bbox_inches="tight", facecolor="white")
        plt.close(fig)

    hourly = read("hour_weekday")
    hourly["trips_per_date"] = hourly["trips"] / hourly["active_dates"]
    volume = hourly.pivot(index="weekday", columns="pickup_hour", values="trips_per_date")
    fare = hourly.pivot(index="weekday", columns="pickup_hour", values="median_fare_usd")
    fig, axes = plt.subplots(2, 1, figsize=(10, 6), layout="constrained")
    for axis, data, title, units, cmap in (
        (axes[0], volume, "Trip frequency by pickup day and hour", "Trips per observed date", "YlGnBu"),
        (axes[1], fare, "Median recorded meter fare by pickup day and hour", "USD per trip", "YlOrBr"),
    ):
        values = data.reindex(index=range(7), columns=range(24))
        image = axis.imshow(values, cmap=cmap, aspect="auto", interpolation="nearest")
        axis.set(yticks=range(7), yticklabels=DAYS, xticks=range(0, 24, 2),
                 title=title, xlabel="New York pickup hour")
        fig.colorbar(image, ax=axis, label=units)
    finish(fig, "pickup_time")

    bands = read("distance_fare").set_index("distance_band").reindex(range(1, 7))
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.5), layout="constrained")
    axes[0].bar(DISTANCE, bands.median_fare_usd, color=BLUE)
    axes[0].set(title="Median recorded meter fare", ylabel="USD per trip", xlabel="Trip distance (miles)")
    axes[1].bar(DISTANCE, bands.trips, color=YELLOW)
    axes[1].set(title="Trips contributing to each fare estimate", ylabel="Trips", xlabel="Trip distance (miles)")
    finish(fig, "distance_fare")

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.5), layout="constrained")
    for direction, axis in zip(("pickup", "dropoff"), axes):
        top = read(f"{direction}_zones").head(10).iloc[::-1]
        labels = [f"{zone} ({int(code)})" if pd.notna(code) else zone
                  for code, zone in zip(top.location_id, top.zone)]
        axis.barh(labels, top.trips, color=BLUE)
        axis.set(title=f"Most frequent {direction} zones", xlabel="Trips")
    finish(fig, "zones")

    duration = read("duration").set_index("duration_band").reindex(range(1, 7))
    payments = read("payments").head(8).iloc[::-1]
    passengers = read("passengers")
    fig, axes = plt.subplots(1, 3, figsize=(13, 4), layout="constrained")
    axes[0].bar(DURATION, duration.trips, color=BLUE)
    axes[0].set(title="Wall-clock trip duration", xlabel="Minutes", ylabel="Trips")
    axes[1].barh(payments.payment_label, payments.trips, color=YELLOW)
    axes[1].set(title="Reported payment methods", xlabel="Trips")
    main_counts = passengers.set_index("passenger_count").trips
    passenger_bars = [int(main_counts.get(n, 0)) for n in range(7)]
    passenger_bars += [int(main_counts.loc[main_counts.index > 6].sum()),
                       int(main_counts.loc[main_counts.index.isna()].sum())]
    axes[2].bar([str(n) for n in range(7)] + ["7+", "Missing"], passenger_bars, color=BLUE)
    axes[2].tick_params(axis="x", labelrotation=35)
    axes[2].set(title="Reported passenger counts", xlabel="Passengers", ylabel="Trips")
    finish(fig, "trip_patterns")
