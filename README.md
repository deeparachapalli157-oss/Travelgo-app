# TravelGo — Cloud-Based Travel Booking Platform

**TravelGo** is a full-stack, cloud-native travel booking web application built with **Python Flask**, **HTML/CSS/JavaScript**, and **AWS SDK for Python (Boto3)**. Users can register, log in, search buses, trains, flights, and hotels from a unified interface, interactively pick bus seats on a live seat map, filter hotels by **Luxury** or **Budget**, inspect booking summaries, view chronological activity history, and cancel reservations with real-time email alerts.

---

## 1. Architecture & AWS Services

| Layer | Technology / AWS Service | Purpose |
| :--- | :--- | :--- |
| **Frontend** | HTML5, CSS3, Vanilla JavaScript (Jinja2 templates) | Responsive UI, interactive bus seat picker, hotel tier filters, confirmation modals |
| **Backend** | Python 3 + Flask + Boto3 | Authentication, route/catalog search, pricing, DynamoDB persistence, SNS publishing |
| **Compute / Hosting** | **Amazon EC2** | Runs the Flask / Gunicorn web application |
| **Database** | **Amazon DynamoDB** | Stores user accounts, booking records, and user activity history |
| **Notifications** | **Amazon SNS** | Sends real-time booking confirmation and cancellation emails |
| **Security** | **AWS IAM Role** | Grants the EC2 instance secure, credential-free access to DynamoDB and SNS |

```text
User Browser
    │  HTTP (Port 5000 / 80)
    ▼
Amazon EC2 (Flask + Boto3 in app.py)
    │  Authenticated via Attached IAM Role (No Hardcoded Keys)
    ├──► Amazon DynamoDB (TravelGo_Users, TravelGo_Bookings, TravelGo_History)
    └──► Amazon SNS Topic ──► Real-time Confirmation & Cancellation Emails
```

---

## 2. Project Folder Structure

All HTML, CSS, and JavaScript live inside `templates/`, and all Python backend logic lives inside `app.py` (no separate `static/` folder is used).

```text
TravelGo/
├── app.py                     # Complete Flask backend & Boto3 AWS integration
├── requirements.txt           # Python dependencies (Flask, boto3, Werkzeug, gunicorn)
├── README.md                  # Full project & AWS deployment documentation
└── templates/                 # All frontend HTML templates (with embedded CSS & JS)
    ├── base.html              # Shared layout, navbar, flash messages, theme CSS
    ├── index.html             # Home landing page & multi-mode quick search
    ├── register.html          # User registration page
    ├── login.html             # User login page
    ├── search.html            # Unified search for Bus, Train, Flight, Hotel (+ Luxury/Budget filter)
    ├── bus_seats.html         # Interactive 32-seat bus deck picker synced with DynamoDB
    ├── booking_summary.html   # Detailed ticket receipt, pricing breakdown & cancel modal
    └── bookings.html          # User dashboard: active/cancelled reservations & history
```

---

## 3. DynamoDB Database Design

TravelGo uses **3 Amazon DynamoDB tables** tailored to user accounts, reservations, and audit history.

### Table Summary

| Table Name | Partition Key (Type) | Sort Key (Type) | Purpose |
| :--- | :--- | :--- | :--- |
| **`TravelGo_Users`** | `email` (`String`) | *None* | Stores registered user profiles and hashed passwords |
| **`TravelGo_Bookings`** | `booking_id` (`String`) | *None* | Stores Bus, Train, Flight, and Hotel bookings & seat assignments |
| **`TravelGo_History`** | `user_email` (`String`) | `event_time` (`String`) | Stores chronological user events (`ACCOUNT_CREATED`, `BOOKING_CREATED`, `BOOKING_CANCELLED`) |

### Detailed Attributes per Table

1. **`TravelGo_Users`**
   - `email` *(Partition Key, String)* — Lowercase user email (e.g., `alex@example.com`)
   - `user_id` *(String)* — Unique ID (e.g., `USR-A1B2C3D4E5`)
   - `full_name` *(String)*
   - `phone` *(String)*
   - `password_hash` *(String)* — Securely salted hash via `werkzeug.security`
   - `created_at` *(String)* — ISO-8601 UTC timestamp

2. **`TravelGo_Bookings`**
   - `booking_id` *(Partition Key, String)* — Unique booking reference (e.g., `TG-8F3A19C2`)
   - `user_email` *(String)* — Owner's email
   - `user_name` *(String)*
   - `travel_type` *(String)* — `bus` | `train` | `flight` | `hotel`
   - `item_id` *(String)* — Catalog item ID (e.g., `BUS-101`, `HTL-401`)
   - `provider_name`, `title`, `origin`, `destination`, `travel_date`, `departure_time` *(Strings)*
   - `seats` *(List of Strings)* — Selected bus seats (e.g., `["1A", "1B"]`)
   - `passengers` *(Number)* — Seat/passenger/night count
   - `hotel_tier` *(String)* — `luxury`, `budget`, or `N/A`
   - `unit_price`, `subtotal`, `tax_amount`, `total_price` *(Numbers / Decimal)*
   - `status` *(String)* — `CONFIRMED` or `CANCELLED`
   - `created_at`, `cancelled_at` *(Strings)*

3. **`TravelGo_History`**
   - `user_email` *(Partition Key, String)*
   - `event_time` *(Sort Key, String)* — ISO-8601 UTC timestamp for chronological sorting
   - `history_id` *(String)*
   - `booking_id` *(String)*
   - `action` *(String)* — `ACCOUNT_CREATED` | `BOOKING_CREATED` | `BOOKING_CANCELLED`
   - `travel_type` *(String)*
   - `summary` *(String)*
   - `amount` *(Number / Decimal)*

---

## 4. Manual Table Creation in AWS Console

Follow these steps in the **AWS Management Console** (ensure you stay in your chosen region, e.g., `us-east-1`):

1. Open **Amazon DynamoDB** in the AWS Console and click **Tables** -> **Create table**.
2. **Create Table 1 (`TravelGo_Users`):**
   - **Table name:** `TravelGo_Users`
   - **Partition key:** `email` (select type **String**)
   - **Sort key:** leave empty
   - **Table settings:** Default settings (On-demand or Provisioned Free Tier) -> Click **Create table**.
3. **Create Table 2 (`TravelGo_Bookings`):**
   - Click **Create table**
   - **Table name:** `TravelGo_Bookings`
   - **Partition key:** `booking_id` (select type **String**)
   - **Sort key:** leave empty
   - Click **Create table**.
4. **Create Table 3 (`TravelGo_History`):**
   - Click **Create table**
   - **Table name:** `TravelGo_History`
   - **Partition key:** `user_email` (select type **String**)
   - **Sort key:** `event_time` (select type **String**)
   - Click **Create table**.
5. Wait until all 3 tables show status **Active**.

### How `app.py` Connects to DynamoDB
`app.py` initializes Boto3 using the region from `AWS_REGION` (default `us-east-1`) and binds to the three tables:
```python
dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
dynamodb_resource.Table("TravelGo_Users")
dynamodb_resource.Table("TravelGo_Bookings")
dynamodb_resource.Table("TravelGo_History")
```
All numeric prices are stored as Python `Decimal` values because DynamoDB does not accept native `float` types.

---

## 5. Amazon SNS Setup (Real-Time Email Alerts)

1. Open **Amazon SNS** in the AWS Console -> **Topics** -> **Create topic**.
2. Choose **Standard**, name it `TravelGo-Alerts`, and click **Create topic**.
3. Copy the **Topic ARN** (looks like `arn:aws:sns:us-east-1:123456789012:TravelGo-Alerts`).
4. Open the topic -> **Create subscription**:
   - **Protocol:** `Email`
   - **Endpoint:** Your email address for testing notifications
   - Click **Create subscription**.
5. Open your email inbox and click **Confirm subscription** in the AWS Notification email.
6. *(Optional)* Set `AUTO_SUBSCRIBE_SNS=true` if you want `app.py` to automatically send an SNS email subscription invite whenever a new user registers.

---

## 6. AWS IAM Role Setup (For EC2)

Never store AWS Access Keys inside `app.py` or on EC2. Instead, attach an IAM Role to the EC2 instance:

1. Open **IAM** in the AWS Console -> **Roles** -> **Create role**.
2. **Trusted entity type:** `AWS service` -> **Use case:** `EC2` -> Click **Next**.
3. Attach permissions (create an inline policy or use scoped policies):
   - Recommended minimal inline JSON policy:
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": [
           "dynamodb:GetItem",
           "dynamodb:PutItem",
           "dynamodb:UpdateItem",
           "dynamodb:Query",
           "dynamodb:Scan"
         ],
         "Resource": [
           "arn:aws:dynamodb:*:*:table/TravelGo_Users",
           "arn:aws:dynamodb:*:*:table/TravelGo_Bookings",
           "arn:aws:dynamodb:*:*:table/TravelGo_History"
         ]
       },
       {
         "Effect": "Allow",
         "Action": [
           "sns:Publish",
           "sns:Subscribe"
         ],
         "Resource": "arn:aws:sns:*:*:TravelGo-Alerts"
       }
     ]
   }
   ```
4. Name the role `TravelGo-EC2-Role` and click **Create role**.

---

## 7. Deploying on Amazon EC2

### Step A: Launch EC2 Instance
1. Open **EC2** -> **Launch instance**.
2. Choose **Amazon Linux 2023** (or **Ubuntu 22.04/24.04**) on `t2.micro` / `t3.micro` (Free Tier).
3. Configure **Security Group** inbound rules:
   - `SSH (TCP 22)` -> Your IP
   - `Custom TCP (5000)` -> `0.0.0.0/0` (for Flask testing) and/or `HTTP (80)` -> `0.0.0.0/0`
4. Expand **Advanced details** -> **IAM instance profile** -> Select **`TravelGo-EC2-Role`**.
5. Launch the instance and connect via SSH.

### Step B: Install Dependencies & Run TravelGo
On **Amazon Linux 2023**:
```bash
sudo dnf update -y
sudo dnf install -y python3 python3-pip git
```
*(On Ubuntu: `sudo apt update && sudo apt install -y python3 python3-pip python3-venv`)*

Copy the `TravelGo/` directory onto your EC2 instance, then set up a virtual environment:
```bash
cd TravelGo
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Set environment variables and start the server:
```bash
export AWS_REGION="us-east-1"
export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:TravelGo-Alerts"
export FLASK_SECRET_KEY="replace-with-a-strong-random-secret"

# Option 1: Development server (port 5000)
python app.py

# Option 2: Production WSGI server with Gunicorn
gunicorn --bind 0.0.0.0:5000 --workers 2 app:app
```

Visit `http://<EC2_PUBLIC_IP>:5000` in your browser.

---

## 8. Local Testing Mode (Without AWS Credentials)

If students want to test the UI and booking flow on their local computer before setting up AWS tables:

```bash
pip install -r requirements.txt
export TRAVELGO_LOCAL_MODE=true   # On Windows PowerShell: $env:TRAVELGO_LOCAL_MODE="true"
python app.py
```
In `TRAVELGO_LOCAL_MODE=true`, TravelGo stores data in `.travelgo_local_db.json` and logs simulated SNS emails to the terminal. Keep `TRAVELGO_LOCAL_MODE` unset (or `false`) on EC2 so real **DynamoDB** and **SNS** are used.

---

## 9. End-to-End Testing Checklist

1. **Health Check:** Open `/health` and verify `"status": "ok"` and table names match.
2. **Registration & Login:** Register a new user at `/register`, verify the item appears in `TravelGo_Users` in DynamoDB Console, then test logout and login at `/login`.
3. **Search & Hotel Filtering:** Open `/search`, switch between **Buses**, **Trains**, **Flights**, and **Hotels**, and test **Luxury Only** vs **Budget Only** hotel filtering.
4. **Interactive Bus Seat Selection:** Choose a bus -> click **Select Seats** -> pick seats (e.g., `2A`, `2B`) -> confirm booking. Re-open the same bus & date and verify `2A` and `2B` now appear as **Booked** (red/disabled).
5. **Booking Summary & SNS Email:** Inspect the generated booking summary page (`/booking/<booking_id>`) and confirm a real-time confirmation email arrived from **Amazon SNS**.
6. **Cancellation & History:** Open **My Bookings** (`/bookings`), cancel a booking, verify its status changes to `CANCELLED`, confirm `BOOKING_CANCELLED` appears in **Activity History** (`TravelGo_History`), and verify the SNS cancellation email arrives.
