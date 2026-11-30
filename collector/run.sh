#!/bin/bash

# V2's Free tier caps usage at 2,000 credits/month. This site has no
# dedicated production meter, so a regular poll costs 2 credits (meters/
# telemetry + site-level /power for production), not 1 as originally
# planned -- 30 minutes would be ~2,880/month and blow the budget. Hourly
# is ~1,440/month + ~30/month for the once-daily inverter call, leaving
# headroom. See oauth.py / main.py for the credit-budget design.
DELAY=3600 # 1 hour

while (true); do
    echo "$(date) Fetching SolarEdge data"
    python3 main.py
    echo "$(date) sleeping $DELAY seconds"
    sleep $DELAY
done
