"""
TravelGo - Cloud-Based Full-Stack Travel Booking Platform
Backend built with Python Flask & AWS SDK (Boto3)

AWS Services Integrated:
  1. Amazon DynamoDB  -> Stores users, bookings, and activity history
  2. Amazon SNS       -> Sends real-time booking and cancellation email alerts
  3. AWS IAM          -> EC2 Instance Profile Role grants secure access (no hardcoded keys)
  4. Amazon EC2       -> Hosts this Flask application in production
"""

from datetime import date, datetime, timezone
from decimal import Decimal
from functools import wraps
import json
import logging
import os
import uuid

import boto3
from boto3.dynamodb.conditions import Attr, Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import (
    Flask,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Application & AWS Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "travelgo-dev-secret-change-in-prod")

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
AUTO_SUBSCRIBE_SNS = os.environ.get("AUTO_SUBSCRIBE_SNS", "false").lower() in ("1", "true", "yes")

# DynamoDB Table Names (must match tables created in AWS Console)
USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "TravelGo_Users")
BOOKINGS_TABLE_NAME = os.environ.get("DYNAMODB_BOOKINGS_TABLE", "TravelGo_Bookings")
HISTORY_TABLE_NAME = os.environ.get("DYNAMODB_HISTORY_TABLE", "TravelGo_History")

# Optional offline testing mode for local development without AWS credentials.
# Keep this False on Amazon EC2 so Boto3 connects directly to DynamoDB & SNS via IAM Role.
LOCAL_DEV_MODE = os.environ.get("TRAVELGO_LOCAL_MODE", "false").lower() in ("1", "true", "yes")
LOCAL_STORE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".travelgo_local_db.json")

TAX_RATE = Decimal("0.08")  # 8% taxes and service fee

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("travelgo")

# ---------------------------------------------------------------------------
# AWS Boto3 Clients (Uses EC2 IAM Role automatically)
# ---------------------------------------------------------------------------
dynamodb_resource = None
sns_client = None

if not LOCAL_DEV_MODE:
    dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
    sns_client = boto3.client("sns", region_name=AWS_REGION)


# ---------------------------------------------------------------------------
# Travel Inventory Catalog (Buses, Trains, Flights, Hotels)
# ---------------------------------------------------------------------------
TRAVEL_CATALOG = {
    "bus": [
        {
            "id": "BUS-101",
            "provider": "TravelGo Express Lines",
            "title": "Executive Sleeper Coach",
            "origin": "New York",
            "destination": "Boston",
            "departure": "07:30 AM",
            "arrival": "12:00 PM",
            "duration": "4h 30m",
            "price": Decimal("45.00"),
            "amenities": ["Wi-Fi", "Power Outlets", "Reclining Seats", "AC"],
            "total_seats": 32,
        },
        {
            "id": "BUS-102",
            "provider": "MetroCruiser Coaches",
            "title": "Prime Intercity Shuttle",
            "origin": "New York",
            "destination": "Washington DC",
            "departure": "09:15 AM",
            "arrival": "01:45 PM",
            "duration": "4h 30m",
            "price": Decimal("39.00"),
            "amenities": ["Wi-Fi", "USB Charging", "Extra Legroom"],
            "total_seats": 32,
        },
        {
            "id": "BUS-103",
            "provider": "Pacific Horizon Bus",
            "title": "Coastal Scenic Cruiser",
            "origin": "San Francisco",
            "destination": "Los Angeles",
            "departure": "08:00 AM",
            "arrival": "03:30 PM",
            "duration": "7h 30m",
            "price": Decimal("58.00"),
            "amenities": ["Wi-Fi", "Panoramic Windows", "Snacks", "AC"],
            "total_seats": 32,
        },
        {
            "id": "BUS-104",
            "provider": "Midwest Rapid Coach",
            "title": "Night Owl Express",
            "origin": "Chicago",
            "destination": "Detroit",
            "departure": "10:00 PM",
            "arrival": "03:15 AM",
            "duration": "5h 15m",
            "price": Decimal("34.00"),
            "amenities": ["Blankets", "Reading Light", "Wi-Fi"],
            "total_seats": 32,
        },
    ],
    "train": [
        {
            "id": "TRN-201",
            "provider": "Acela High-Speed Rail",
            "title": "Northeast Corridor Express",
            "origin": "New York",
            "destination": "Washington DC",
            "departure": "08:00 AM",
            "arrival": "10:55 AM",
            "duration": "2h 55m",
            "price": Decimal("115.00"),
            "cabin": "Business Class",
            "amenities": ["High-Speed Wi-Fi", "Cafe Car", "Quiet Car", "Power"],
        },
        {
            "id": "TRN-202",
            "provider": "Atlantic Rail Service",
            "title": "Coastal Starliner",
            "origin": "Boston",
            "destination": "New York",
            "departure": "01:30 PM",
            "arrival": "05:10 PM",
            "duration": "3h 40m",
            "price": Decimal("82.00"),
            "cabin": "Standard Reserved",
            "amenities": ["Wi-Fi", "Bistro Access", "Baggage Storage"],
        },
        {
            "id": "TRN-203",
            "provider": "Sierra Rail Express",
            "title": "Bay-to-Basin Rail",
            "origin": "San Francisco",
            "destination": "Los Angeles",
            "departure": "07:45 AM",
            "arrival": "04:15 PM",
            "duration": "8h 30m",
            "price": Decimal("94.00"),
            "cabin": "Observation Lounge",
            "amenities": ["Sightseer Car", "Dining Car", "Power Outlets"],
        },
    ],
    "flight": [
        {
            "id": "FLT-301",
            "provider": "SkyJet Airways",
            "title": "Nonstop Jet SJ-402",
            "origin": "New York",
            "destination": "Miami",
            "departure": "10:20 AM",
            "arrival": "01:35 PM",
            "duration": "3h 15m",
            "price": Decimal("189.00"),
            "cabin": "Economy Plus",
            "amenities": ["Carry-on Included", "In-Flight Wi-Fi", "Refreshments"],
        },
        {
            "id": "FLT-302",
            "provider": "Horizon Air",
            "title": "Direct Express HA-819",
            "origin": "Chicago",
            "destination": "San Francisco",
            "departure": "06:45 AM",
            "arrival": "09:20 AM",
            "duration": "4h 35m",
            "price": Decimal("245.00"),
            "cabin": "Main Cabin",
            "amenities": ["Seatback Screen", "Snacks", "USB-C Power"],
        },
        {
            "id": "FLT-303",
            "provider": "AeroCoast Airlines",
            "title": "Pacific Shuttle AC-118",
            "origin": "Los Angeles",
            "destination": "Seattle",
            "departure": "02:10 PM",
            "arrival": "04:55 PM",
            "duration": "2h 45m",
            "price": Decimal("155.00"),
            "cabin": "Economy",
            "amenities": ["Live TV", "Free Messaging", "Personal Item"],
        },
    ],
    "hotel": [
        {
            "id": "HTL-401",
            "provider": "The Aurelia Grand",
            "title": "5-Star Skyline Suite",
            "origin": "New York",
            "destination": "New York",
            "tier": "luxury",
            "rating": "4.9",
            "price": Decimal("320.00"),
            "amenities": ["Rooftop Pool", "Spa & Sauna", "Breakfast Included", "Concierge"],
        },
        {
            "id": "HTL-402",
            "provider": "Solstice Ocean Resort",
            "title": "Beachfront Luxury Villa",
            "origin": "Miami",
            "destination": "Miami",
            "tier": "luxury",
            "rating": "4.8",
            "price": Decimal("285.00"),
            "amenities": ["Private Beach", "Infinity Pool", "Fine Dining", "Valet"],
        },
        {
            "id": "HTL-403",
            "provider": "UrbanStay Inn",
            "title": "Smart Comfort Queen Room",
            "origin": "New York",
            "destination": "New York",
            "tier": "budget",
            "rating": "4.3",
            "price": Decimal("95.00"),
            "amenities": ["Free Wi-Fi", "24/7 Check-in", "Subway Access", "Coffee Bar"],
        },
        {
            "id": "HTL-404",
            "provider": "HarborLight Budget Suites",
            "title": "Cozy Traveler Studio",
            "origin": "Boston",
            "destination": "Boston",
            "tier": "budget",
            "rating": "4.4",
            "price": Decimal("88.00"),
            "amenities": ["Free Wi-Fi", "Kitchenette", "Express Checkout"],
        },
        {
            "id": "HTL-405",
            "provider": "Pacific Crest Palace",
            "title": "Presidential Bay View Room",
            "origin": "San Francisco",
            "destination": "San Francisco",
            "tier": "luxury",
            "rating": "4.9",
            "price": Decimal("340.00"),
            "amenities": ["Bay Terrace", "Michelin Bistro", "Fitness Club", "Airport Transfer"],
        },
        {
            "id": "HTL-406",
            "provider": "Route66 Value Lodge",
            "title": "Clean & Classic Double Room",
            "origin": "Los Angeles",
            "destination": "Los Angeles",
            "tier": "budget",
            "rating": "4.2",
            "price": Decimal("79.00"),
            "amenities": ["Free Parking", "Free Wi-Fi", "Continental Breakfast"],
        },
    ],
}

# Standard 32-seat bus layout (8 rows x 4 seats: A, B | aisle | C, D)
BUS_SEAT_ROWS = [
    [f"{row}{col}" for col in ("A", "B", "C", "D")]
    for row in range(1, 9)
]


# ---------------------------------------------------------------------------
# Local Dev Fallback Store (only used when TRAVELGO_LOCAL_MODE=true)
# ---------------------------------------------------------------------------
def _load_local_db():
    if not os.path.exists(LOCAL_STORE_PATH):
        return {"users": {}, "bookings": {}, "history": []}
    with open(LOCAL_STORE_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _save_local_db(data):
    def _default_serializer(obj):
        if isinstance(obj, Decimal):
            return str(obj)
        raise TypeError(f"Object of type {type(obj)} is not JSON serializable")

    with open(LOCAL_STORE_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, default=_default_serializer)


# ---------------------------------------------------------------------------
# Data Access Layer (Amazon DynamoDB via Boto3 + Optional Local Mode)
# ---------------------------------------------------------------------------
def get_table(table_name):
    return dynamodb_resource.Table(table_name)


def db_get_user(email):
    email = email.strip().lower()
    if LOCAL_DEV_MODE:
        return _load_local_db()["users"].get(email)
    resp = get_table(USERS_TABLE_NAME).get_item(Key={"email": email})
    return resp.get("Item")


def db_create_user(user_item):
    if LOCAL_DEV_MODE:
        db = _load_local_db()
        db["users"][user_item["email"]] = user_item
        _save_local_db(db)
        return
    get_table(USERS_TABLE_NAME).put_item(
        Item=user_item,
        ConditionExpression="attribute_not_exists(email)",
    )


def db_create_booking(booking_item):
    if LOCAL_DEV_MODE:
        db = _load_local_db()
        db["bookings"][booking_item["booking_id"]] = booking_item
        _save_local_db(db)
        return
    get_table(BOOKINGS_TABLE_NAME).put_item(Item=booking_item)


def db_get_booking(booking_id):
    if LOCAL_DEV_MODE:
        return _load_local_db()["bookings"].get(booking_id)
    resp = get_table(BOOKINGS_TABLE_NAME).get_item(Key={"booking_id": booking_id})
    return resp.get("Item")


def db_get_user_bookings(user_email):
    user_email = user_email.strip().lower()
    if LOCAL_DEV_MODE:
        items = [
            b for b in _load_local_db()["bookings"].values()
            if b.get("user_email") == user_email
        ]
    else:
        table = get_table(BOOKINGS_TABLE_NAME)
        items = []
        scan_kwargs = {"FilterExpression": Attr("user_email").eq(user_email)}
        while True:
            resp = table.scan(**scan_kwargs)
            items.extend(resp.get("Items", []))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
    items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return items


def db_get_booked_bus_seats(bus_id, travel_date):
    if LOCAL_DEV_MODE:
        booked = []
        for b in _load_local_db()["bookings"].values():
            if (
                b.get("travel_type") == "bus"
                and b.get("item_id") == bus_id
                and b.get("travel_date") == travel_date
                and b.get("status") == "CONFIRMED"
            ):
                booked.extend(b.get("seats", []))
        return set(booked)

    table = get_table(BOOKINGS_TABLE_NAME)
    booked = set()
    scan_kwargs = {
        "FilterExpression": (
            Attr("travel_type").eq("bus")
            & Attr("item_id").eq(bus_id)
            & Attr("travel_date").eq(travel_date)
            & Attr("status").eq("CONFIRMED")
        )
    }
    while True:
        resp = table.scan(**scan_kwargs)
        for item in resp.get("Items", []):
            booked.update(item.get("seats", []))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key
    return booked


def db_cancel_booking(booking_id, cancelled_at):
    if LOCAL_DEV_MODE:
        db = _load_local_db()
        booking = db["bookings"].get(booking_id)
        if booking:
            booking["status"] = "CANCELLED"
            booking["cancelled_at"] = cancelled_at
            _save_local_db(db)
        return booking

    resp = get_table(BOOKINGS_TABLE_NAME).update_item(
        Key={"booking_id": booking_id},
        UpdateExpression="SET #s = :cancelled, cancelled_at = :ts",
        ConditionExpression="attribute_exists(booking_id) AND #s = :confirmed",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={
            ":cancelled": "CANCELLED",
            ":confirmed": "CONFIRMED",
            ":ts": cancelled_at,
        },
        ReturnValues="ALL_NEW",
    )
    return resp.get("Attributes")


def db_add_history(user_email, action, booking_id, travel_type, summary, amount=Decimal("0.00")):
    event_time = datetime.now(timezone.utc).isoformat()
    history_item = {
        "user_email": user_email.strip().lower(),
        "event_time": event_time,
        "history_id": f"HIST-{uuid.uuid4().hex[:10].upper()}",
        "booking_id": booking_id,
        "action": action,
        "travel_type": travel_type,
        "summary": summary,
        "amount": Decimal(str(amount)),
    }
    if LOCAL_DEV_MODE:
        db = _load_local_db()
        db["history"].append(history_item)
        _save_local_db(db)
        return
    get_table(HISTORY_TABLE_NAME).put_item(Item=history_item)


def db_get_user_history(user_email):
    user_email = user_email.strip().lower()
    if LOCAL_DEV_MODE:
        items = [
            h for h in _load_local_db()["history"]
            if h.get("user_email") == user_email
        ]
        items.sort(key=lambda x: x.get("event_time", ""), reverse=True)
        return items

    resp = get_table(HISTORY_TABLE_NAME).query(
        KeyConditionExpression=Key("user_email").eq(user_email),
        ScanIndexForward=False,
    )
    return resp.get("Items", [])


# ---------------------------------------------------------------------------
# Amazon SNS Notification Helpers
# ---------------------------------------------------------------------------
def subscribe_user_to_sns(email):
    """Subscribes a newly registered email to the TravelGo SNS Topic (if enabled)."""
    if LOCAL_DEV_MODE or not SNS_TOPIC_ARN or not AUTO_SUBSCRIBE_SNS:
        return False
    try:
        sns_client.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=email,
        )
        logger.info("Subscribed %s to SNS topic %s", email, SNS_TOPIC_ARN)
        return True
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.warning("SNS subscription failed for %s: %s", email, exc)
        return False


def send_sns_notification(subject, message):
    """
    Publishes a real-time email notification to Amazon SNS.
    Returns (sent: bool, info_message: str).
    """
    if LOCAL_DEV_MODE:
        logger.info("[LOCAL SNS MOCK] Subject: %s | Message:\n%s", subject, message)
        return True, "Simulated SNS email logged locally (LOCAL_DEV_MODE=true)."

    if not SNS_TOPIC_ARN:
        logger.info("SNS_TOPIC_ARN not configured; skipping email publish for '%s'.", subject)
        return False, "SNS_TOPIC_ARN is not set; email alert skipped."

    try:
        resp = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=message,
        )
        message_id = resp.get("MessageId", "")
        logger.info("Published SNS notification (%s): %s", message_id, subject)
        return True, f"Email alert sent via Amazon SNS (MessageId: {message_id})."
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to publish SNS notification: %s", exc)
        return False, f"SNS notification warning: {exc}"


# ---------------------------------------------------------------------------
# Utility & Authentication Helpers
# ---------------------------------------------------------------------------
def find_catalog_item(travel_type, item_id):
    for item in TRAVEL_CATALOG.get(travel_type, []):
        if item["id"] == item_id:
            return item
    return None


def compute_pricing(unit_price, quantity):
    unit_dec = Decimal(str(unit_price))
    subtotal = (unit_dec * Decimal(quantity)).quantize(Decimal("0.01"))
    tax = (subtotal * TAX_RATE).quantize(Decimal("0.01"))
    total = (subtotal + tax).quantize(Decimal("0.01"))
    return subtotal, tax, total


def login_required(view_func):
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if "user_email" not in session:
            flash("Please log in to continue with your booking.", "warning")
            return redirect(url_for("login", next=request.full_path))
        return view_func(*args, **kwargs)

    return wrapped


@app.context_processor
def inject_globals():
    return {
        "current_user_email": session.get("user_email"),
        "current_user_name": session.get("user_name"),
        "today_iso": date.today().isoformat(),
        "local_dev_mode": LOCAL_DEV_MODE,
    }


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    featured = {
        "bus": TRAVEL_CATALOG["bus"][:2],
        "train": TRAVEL_CATALOG["train"][:2],
        "flight": TRAVEL_CATALOG["flight"][:2],
        "hotel": TRAVEL_CATALOG["hotel"][:3],
    }
    return render_template("index.html", featured=featured)


@app.route("/register", methods=["GET", "POST"])
def register():
    if "user_email" in session:
        return redirect(url_for("index"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if not full_name or not email or not password:
            flash("Full name, email, and password are required.", "error")
            return render_template("register.html")

        if password != confirm_password:
            flash("Passwords do not match.", "error")
            return render_template("register.html")

        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "error")
            return render_template("register.html")

        try:
            existing = db_get_user(email)
            if existing:
                flash("An account with this email already exists. Please log in.", "error")
                return redirect(url_for("login"))

            user_item = {
                "email": email,
                "user_id": f"USR-{uuid.uuid4().hex[:10].upper()}",
                "full_name": full_name,
                "phone": phone,
                "password_hash": generate_password_hash(password),
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            db_create_user(user_item)
            db_add_history(
                user_email=email,
                action="ACCOUNT_CREATED",
                booking_id="N/A",
                travel_type="account",
                summary=f"Registered TravelGo account for {full_name}",
            )
            subscribe_user_to_sns(email)

            session["user_email"] = email
            session["user_name"] = full_name
            flash(f"Welcome to TravelGo, {full_name}! Your account is ready.", "success")
            return redirect(url_for("search"))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during registration: %s", exc)
            flash(
                "Unable to reach Amazon DynamoDB. Verify EC2 IAM Role, AWS region, and table names.",
                "error",
            )

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if "user_email" in session:
        return redirect(url_for("index"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Please enter both email and password.", "error")
            return render_template("login.html")

        try:
            user = db_get_user(email)
            if not user or not check_password_hash(user.get("password_hash", ""), password):
                flash("Invalid email or password.", "error")
                return render_template("login.html")

            session["user_email"] = user["email"]
            session["user_name"] = user.get("full_name", email)
            flash(f"Welcome back, {session['user_name']}!", "success")

            next_url = request.args.get("next")
            if next_url and next_url.startswith("/"):
                return redirect(next_url)
            return redirect(url_for("search"))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during login: %s", exc)
            flash(
                "Could not connect to Amazon DynamoDB. Check IAM Role and table configuration.",
                "error",
            )

    return render_template("login.html")


@app.route("/logout")
def logout():
    session.clear()
    flash("You have been logged out safely.", "info")
    return redirect(url_for("index"))


@app.route("/search")
def search():
    travel_type = request.args.get("type", "all").strip().lower()
    query = request.args.get("q", "").strip().lower()
    origin = request.args.get("origin", "").strip().lower()
    destination = request.args.get("destination", "").strip().lower()
    travel_date = request.args.get("date", "").strip() or date.today().isoformat()
    hotel_tier = request.args.get("tier", "all").strip().lower()

    if travel_type not in ("all", "bus", "train", "flight", "hotel"):
        travel_type = "all"

    categories = ["bus", "train", "flight", "hotel"] if travel_type == "all" else [travel_type]
    results = []

    for cat in categories:
        for item in TRAVEL_CATALOG.get(cat, []):
            item_origin = item.get("origin", "").lower()
            item_dest = item.get("destination", "").lower()
            searchable = " ".join(
                [item["provider"], item["title"], item_origin, item_dest, item.get("tier", "")]
            ).lower()

            if query and query not in searchable:
                continue
            if origin and origin not in item_origin:
                continue
            if destination and destination not in item_dest:
                continue
            if cat == "hotel" and hotel_tier in ("luxury", "budget"):
                if item.get("tier") != hotel_tier:
                    continue

            enriched = dict(item)
            enriched["travel_type"] = cat
            results.append(enriched)

    return render_template(
        "search.html",
        results=results,
        selected_type=travel_type,
        query=request.args.get("q", ""),
        origin=request.args.get("origin", ""),
        destination=request.args.get("destination", ""),
        travel_date=travel_date,
        hotel_tier=hotel_tier,
    )


@app.route("/bus-seats/<bus_id>", methods=["GET", "POST"])
@login_required
def bus_seats(bus_id):
    bus = find_catalog_item("bus", bus_id)
    if not bus:
        flash("Selected bus route was not found.", "error")
        return redirect(url_for("search", type="bus"))

    travel_date = (
        request.form.get("travel_date")
        or request.args.get("date")
        or date.today().isoformat()
    ).strip()

    try:
        booked_seats = db_get_booked_bus_seats(bus_id, travel_date)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Error fetching booked bus seats: %s", exc)
        booked_seats = set()
        flash("Could not load live seat availability from DynamoDB.", "warning")

    if request.method == "POST":
        raw_seats = request.form.get("selected_seats", "").strip()
        selected_seats = [s.strip().upper() for s in raw_seats.split(",") if s.strip()]
        valid_seats = {seat for row in BUS_SEAT_ROWS for seat in row}

        if not selected_seats:
            flash("Please select at least one bus seat before confirming.", "error")
            return render_template(
                "bus_seats.html",
                bus=bus,
                seat_rows=BUS_SEAT_ROWS,
                booked_seats=booked_seats,
                travel_date=travel_date,
            )

        if any(seat not in valid_seats for seat in selected_seats):
            flash("One or more selected seats are invalid.", "error")
            return render_template(
                "bus_seats.html",
                bus=bus,
                seat_rows=BUS_SEAT_ROWS,
                booked_seats=booked_seats,
                travel_date=travel_date,
            )

        conflict = set(selected_seats).intersection(booked_seats)
        if conflict:
            flash(
                f"Seats {', '.join(sorted(conflict))} were already booked. Please choose other seats.",
                "error",
            )
            return render_template(
                "bus_seats.html",
                bus=bus,
                seat_rows=BUS_SEAT_ROWS,
                booked_seats=booked_seats,
                travel_date=travel_date,
            )

        subtotal, tax, total = compute_pricing(bus["price"], len(selected_seats))
        booking_id = f"TG-{uuid.uuid4().hex[:8].upper()}"
        created_at = datetime.now(timezone.utc).isoformat()
        user_email = session["user_email"]
        user_name = session.get("user_name", user_email)

        booking_item = {
            "booking_id": booking_id,
            "user_email": user_email,
            "user_name": user_name,
            "travel_type": "bus",
            "item_id": bus["id"],
            "provider_name": bus["provider"],
            "title": bus["title"],
            "origin": bus["origin"],
            "destination": bus["destination"],
            "travel_date": travel_date,
            "departure_time": bus["departure"],
            "seats": sorted(selected_seats),
            "passengers": len(selected_seats),
            "hotel_tier": "N/A",
            "unit_price": bus["price"],
            "subtotal": subtotal,
            "tax_amount": tax,
            "total_price": total,
            "status": "CONFIRMED",
            "created_at": created_at,
        }

        try:
            db_create_booking(booking_item)
            summary_text = (
                f"Bus: {bus['provider']} ({bus['origin']} -> {bus['destination']}) "
                f"on {travel_date} | Seats: {', '.join(sorted(selected_seats))}"
            )
            db_add_history(
                user_email=user_email,
                action="BOOKING_CREATED",
                booking_id=booking_id,
                travel_type="bus",
                summary=summary_text,
                amount=total,
            )

            email_body = (
                f"Hello {user_name},\n\n"
                f"Your TravelGo BUS reservation is CONFIRMED!\n\n"
                f"Booking Reference : {booking_id}\n"
                f"Passenger Email   : {user_email}\n"
                f"Operator          : {bus['provider']} - {bus['title']}\n"
                f"Route             : {bus['origin']} -> {bus['destination']}\n"
                f"Travel Date       : {travel_date} ({bus['departure']})\n"
                f"Selected Seats    : {', '.join(sorted(selected_seats))}\n"
                f"Total Paid        : ${total}\n\n"
                f"Thank you for booking with TravelGo!"
            )
            _, sns_info = send_sns_notification(
                subject=f"TravelGo Bus Booking Confirmed ({booking_id})",
                message=email_body,
            )
            flash(f"Bus seats confirmed! {sns_info}", "success")
            return redirect(url_for("booking_summary", booking_id=booking_id))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("Error saving bus booking: %s", exc)
            flash("Failed to save bus booking to Amazon DynamoDB.", "error")

    return render_template(
        "bus_seats.html",
        bus=bus,
        seat_rows=BUS_SEAT_ROWS,
        booked_seats=booked_seats,
        travel_date=travel_date,
    )


@app.route("/book/<travel_type>/<item_id>", methods=["POST"])
@login_required
def create_booking(travel_type, item_id):
    if travel_type not in ("train", "flight", "hotel"):
        flash("Invalid booking category.", "error")
        return redirect(url_for("search"))

    item = find_catalog_item(travel_type, item_id)
    if not item:
        flash("Selected travel option was not found.", "error")
        return redirect(url_for("search", type=travel_type))

    travel_date = request.form.get("travel_date", "").strip() or date.today().isoformat()
    try:
        quantity = int(request.form.get("quantity", "1"))
        if quantity < 1 or quantity > 10:
            raise ValueError("Quantity out of range")
    except ValueError:
        flash("Please choose between 1 and 10 passengers/nights.", "error")
        return redirect(url_for("search", type=travel_type))

    subtotal, tax, total = compute_pricing(item["price"], quantity)
    booking_id = f"TG-{uuid.uuid4().hex[:8].upper()}"
    created_at = datetime.now(timezone.utc).isoformat()
    user_email = session["user_email"]
    user_name = session.get("user_name", user_email)

    route_label = (
        f"{item['origin']} (Hotel Stay)"
        if travel_type == "hotel"
        else f"{item['origin']} -> {item['destination']}"
    )

    booking_item = {
        "booking_id": booking_id,
        "user_email": user_email,
        "user_name": user_name,
        "travel_type": travel_type,
        "item_id": item["id"],
        "provider_name": item["provider"],
        "title": item["title"],
        "origin": item["origin"],
        "destination": item["destination"],
        "travel_date": travel_date,
        "departure_time": item.get("departure", "Check-in 2:00 PM"),
        "seats": [],
        "passengers": quantity,
        "hotel_tier": item.get("tier", "N/A"),
        "unit_price": item["price"],
        "subtotal": subtotal,
        "tax_amount": tax,
        "total_price": total,
        "status": "CONFIRMED",
        "created_at": created_at,
    }

    try:
        db_create_booking(booking_item)
        unit_label = "nights" if travel_type == "hotel" else "passengers"
        summary_text = (
            f"{travel_type.title()}: {item['provider']} ({route_label}) "
            f"on {travel_date} | {quantity} {unit_label}"
        )
        db_add_history(
            user_email=user_email,
            action="BOOKING_CREATED",
            booking_id=booking_id,
            travel_type=travel_type,
            summary=summary_text,
            amount=total,
        )

        email_body = (
            f"Hello {user_name},\n\n"
            f"Your TravelGo {travel_type.upper()} reservation is CONFIRMED!\n\n"
            f"Booking Reference : {booking_id}\n"
            f"Account Email     : {user_email}\n"
            f"Provider          : {item['provider']} - {item['title']}\n"
            f"Route / Location  : {route_label}\n"
            f"Date              : {travel_date}\n"
            f"Quantity          : {quantity} {unit_label}\n"
            f"Total Paid        : ${total}\n\n"
            f"Thank you for choosing TravelGo!"
        )
        _, sns_info = send_sns_notification(
            subject=f"TravelGo {travel_type.title()} Booking Confirmed ({booking_id})",
            message=email_body,
        )
        flash(f"Booking confirmed! {sns_info}", "success")
        return redirect(url_for("booking_summary", booking_id=booking_id))
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Error creating %s booking: %s", travel_type, exc)
        flash("Failed to save booking to Amazon DynamoDB.", "error")
        return redirect(url_for("search", type=travel_type))


@app.route("/booking/<booking_id>")
@login_required
def booking_summary(booking_id):
    try:
        booking = db_get_booking(booking_id)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Error reading booking %s: %s", booking_id, exc)
        flash("Could not retrieve booking from Amazon DynamoDB.", "error")
        return redirect(url_for("bookings"))

    if not booking or booking.get("user_email") != session["user_email"]:
        flash("Booking not found or you do not have permission to view it.", "error")
        return redirect(url_for("bookings"))

    return render_template("booking_summary.html", booking=booking)


@app.route("/bookings")
@login_required
def bookings():
    user_email = session["user_email"]
    status_filter = request.args.get("status", "all").strip().upper()

    try:
        user_bookings = db_get_user_bookings(user_email)
        user_history = db_get_user_history(user_email)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Error loading user dashboard for %s: %s", user_email, exc)
        user_bookings = []
        user_history = []
        flash("Unable to load bookings from Amazon DynamoDB.", "error")

    if status_filter in ("CONFIRMED", "CANCELLED"):
        filtered_bookings = [b for b in user_bookings if b.get("status") == status_filter]
    else:
        status_filter = "ALL"
        filtered_bookings = user_bookings

    confirmed_count = sum(1 for b in user_bookings if b.get("status") == "CONFIRMED")
    cancelled_count = sum(1 for b in user_bookings if b.get("status") == "CANCELLED")

    return render_template(
        "bookings.html",
        bookings=filtered_bookings,
        history=user_history,
        status_filter=status_filter,
        total_count=len(user_bookings),
        confirmed_count=confirmed_count,
        cancelled_count=cancelled_count,
    )


@app.route("/cancel/<booking_id>", methods=["POST"])
@login_required
def cancel_booking(booking_id):
    user_email = session["user_email"]
    user_name = session.get("user_name", user_email)

    try:
        booking = db_get_booking(booking_id)
        if not booking or booking.get("user_email") != user_email:
            flash("Booking not found or unauthorized.", "error")
            return redirect(url_for("bookings"))

        if booking.get("status") == "CANCELLED":
            flash("This booking has already been cancelled.", "info")
            return redirect(url_for("booking_summary", booking_id=booking_id))

        cancelled_at = datetime.now(timezone.utc).isoformat()
        db_cancel_booking(booking_id, cancelled_at)

        db_add_history(
            user_email=user_email,
            action="BOOKING_CANCELLED",
            booking_id=booking_id,
            travel_type=booking.get("travel_type", "travel"),
            summary=f"Cancelled {booking.get('travel_type', '').title()} booking {booking_id} ({booking.get('provider_name')})",
            amount=booking.get("total_price", Decimal("0.00")),
        )

        email_body = (
            f"Hello {user_name},\n\n"
            f"Your TravelGo booking has been CANCELLED as requested.\n\n"
            f"Booking Reference : {booking_id}\n"
            f"Type              : {booking.get('travel_type', '').upper()}\n"
            f"Provider          : {booking.get('provider_name')} - {booking.get('title')}\n"
            f"Travel Date       : {booking.get('travel_date')}\n"
            f"Refund Amount     : ${booking.get('total_price')}\n"
            f"Cancelled At (UTC): {cancelled_at}\n\n"
            f"If you did not request this cancellation, please contact TravelGo Support."
        )
        _, sns_info = send_sns_notification(
            subject=f"TravelGo Booking Cancelled ({booking_id})",
            message=email_body,
        )
        flash(f"Booking {booking_id} cancelled. {sns_info}", "success")
        return redirect(url_for("booking_summary", booking_id=booking_id))
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Error cancelling booking %s: %s", booking_id, exc)
        flash("Failed to cancel booking in Amazon DynamoDB.", "error")
        return redirect(url_for("bookings"))


@app.route("/health")
def health():
    return jsonify(
        {
            "status": "ok",
            "service": "TravelGo",
            "aws_region": AWS_REGION,
            "local_dev_mode": LOCAL_DEV_MODE,
            "tables": {
                "users": USERS_TABLE_NAME,
                "bookings": BOOKINGS_TABLE_NAME,
                "history": HISTORY_TABLE_NAME,
            },
            "sns_configured": bool(SNS_TOPIC_ARN),
        }
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    debug_mode = os.environ.get("FLASK_DEBUG", "false").lower() in ("1", "true", "yes")
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
