import os

DATABASE_URL = os.environ["DATABASE_URL"]
STORE_TZ = os.environ.get("STORE_TZ", "Asia/Kolkata")  # one chain, one time zone

# Test only: lets a batch carry its own receive time so the harness can replay past days.
ALLOW_CLOCK_OVERRIDE = os.environ.get("ALLOW_CLOCK_OVERRIDE") == "1"

MAX_BATCH = 500           # keeps transactions and store locks short
BUSINESS_DAY_START_HOUR = 2   # a sale at 01:30 still belongs to the previous day

# Day close. A day closes at 02:00 plus an optional grace, then late events become adjustments.
CLOSE_GRACE_MIN = int(os.environ.get("CLOSE_GRACE_MIN", "0"))
AUTO_CLOSE = os.environ.get("AUTO_CLOSE", "1") == "1"
CLOSE_POLL_SECONDS = int(os.environ.get("CLOSE_POLL_SECONDS", "30"))

# Gift cards. Worst-case offline overspend per card is K x L (2 x $25 = $50 by default).
GIFT_MAX_OFFLINE_STORES = int(os.environ.get("GIFT_MAX_OFFLINE_STORES", "2"))     # K
GIFT_OFFLINE_LIMIT_MINOR = int(os.environ.get("GIFT_OFFLINE_LIMIT_MINOR", "2500"))  # L

ONLINE_STORE_ID = 0       # online redemptions and card issues live in their own id namespace
