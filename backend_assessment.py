# (Q1)  The “except Exception as e”  line catches the error before Sentry can auto-detect it.
#  Inside the block, self.retry tries to carry out the task again. 
# When max retries are reached, Celery raises “MaxRetriesExceededError” instead of the original exception, hiding the root cause

# FIX:
import sentry_sdk

@shared_task(bind=True, max_retries=3)
def process_video(self, video_id):
    try:
        video = PostVideo.objects.get(id=video_id)
    except PostVideo.DoesNotExist:
        return
    try:
        result = run_ffmpeg(video.file_path)
        video.status = 'done'
        video.save()
    except Exception as e:
        if self.request.retries >= self.max_retries:
            video.status = 'failed'
            video.save()
            sentry_sdk.capture_exception(e)  
            raise e 

        raise self.retry(exc=e, countdown=30)


# (Q2)  This is a race condition caused by concurrent requests (e.g An admin double-clicking the approve button or two admins clicking it at the same time, or an admin trying to approve a reward before the other admin is done with the approval process).
# Because the status check (if reward.status != claimed) and the database update (reward.save()) are not atomic and span an external network call to paystack, 
# two HTTP requests can fetch the same row while its status is still “claimed”, both pass the check, and both trigger an independent API transfer with Paystack.

# FIX:
from django.db import transaction
from rest_framework.response import Response

def approve_reward(request, reward_id):
    # Phase 1: Reserve state and release DB lock immediately
    with transaction.atomic():
        reward = Reward.objects.select_for_update().get(pk=reward_id)
        if reward.status != 'claimed':
            return Response({'error': 'Not claimable'}, status=400)
        
        reward.status = 'processing'
        reward.save(update_fields=['status'])

    # Phase 2: External HTTP network request outside DB transaction
    try:
        result = PaystackService.initiate_transfer(
            amount=reward.amount,
            recipient=reward.paystack_recipient_code,
        )
        reward.status = 'approved'
        reward.transfer_code = result['transfer_code']
        reward.save(update_fields=['status', 'transfer_code'])
        return Response({'detail': 'Approved'})
    except Exception:
        reward.status = 'claimed'  # Revert on failure
        reward.save(update_fields=['status'])
        return Response({'error': 'Payment failed'}, status=500)

# (Q3) Django will either ask for a default value during makemigrations or fail at runtime because all 500,000 existing rows would receive the exact same default value and the fields are meant to be unique.
# The database tables will also be locked because filling all  500,000 rows with a non-nullable, unique column forces a full table rewrite and index builds, blocking all read/write traffic and causing request timeouts (downtime).

# FIX:
# 1. Add the new field as nullable and non-unique.
# 2. Backfill the new field with unique values in batches (e.g. 3000 rows at a time) to avoid locking the entire table.
# 3. Once all rows are backfilled, alter the field to be non-nullable and unique.

# 1
class Migration(migrations.Migration):
    dependencies = [('post', '0059_previous')]

    operations = [
        migrations.AddField(
            model_name='post',
            name='content_hash',
            field=models.CharField(max_length=64, null=True, blank=True),
        ),
    ]

# 2
import hashlib
from post.models import Post

def backfill_content_hashes(batch_size=3000):
    while True:
        # Fetch IDs in batches to avoid loading large querysets into memory
        post_ids = list(
            Post.objects.filter(content_hash__isnull=True)
            .values_list('id', flat=True)[:batch_size]
        )
        if not post_ids:
            break

        posts = Post.objects.filter(id__in=post_ids)
        for post in posts:
            post.content_hash = hashlib.sha256(post.content.encode()).hexdigest()

        Post.objects.bulk_update(posts, ['content_hash'])

# 3
# 0061_make_content_hash_unique.py
from django.db import migrations, models
from django.contrib.postgres.operations import AddIndexConcurrently

class Migration(migrations.Migration):
    atomic = False  # Required for concurrent index creation in Postgres

    dependencies = [('post', '0060_add_content_hash_nullable')]

    operations = [
        AddIndexConcurrently(
            model_name='post',
            index=models.Index(fields=['content_hash'], name='post_content_hash_uniq', unique=True),
        ),
        migrations.AlterField(
            model_name='post',
            name='content_hash',
            field=models.CharField(max_length=64, unique=True, null=False),
        ),
    ]


# (Q4) A naive single-task approach causes memory bloat, worker timeouts, 
# and queue starvation by sequentially making 50,000 individual HTTP requests;
#  this is prevented by applying a batching strategy that groups the requests into smaller chunks (e.g. 1000 requests per batch) and processes them in parallel.

# FIX:

# 1. The Celery Task
@shared_task(bind=True, max_retries=3, queue='notifications')
def send_notification_batch(self, author_name, post_title, recipient_ids):
    tokens = list(Device.objects.filter(user_id__in=recipient_ids, is_active=True).values_list('push_token', flat=True))
    if not tokens:
        return
        
    try:
        push_service.send_multicast(tokens=tokens, title=f"New post from {author_name}", body=post_title[:100])
    except Exception as exc:
        raise self.retry(exc=exc, countdown=30)


# 2. The Application Trigger
def on_post_published(post):
    CHUNK_SIZE = 1000
    follower_ids = list(post.author.followers.values_list('id', flat=True))

    for i in range(0, len(follower_ids), CHUNK_SIZE):
        chunk = follower_ids[i:i + CHUNK_SIZE]
        send_notification_batch.delay(post.author.username, post.title, chunk)
    
# (Q5) Query Purpose: This query fetches the 20 most recent open support tickets assigned to the currently logged-in operator for display on the admin dashboard.
# Recommended Index
# Add a composite B-tree index on (assigned_operator, status, -created_at) in your Django model's Meta options:

class SupportTicket(models.Model):
    # fields...

    class Meta:
        indexes = [
            models.Index(
                fields=['assigned_operator', 'status', '-created_at'],
                name='ticket_operator_status_created_idx'
            ),
        ]

# Follows the ESR Rule (Equality, Sort, Range): Places exact-match equality filters (assigned_operator, status) first, 
# followed by the ordering column (-created_at).
# Eliminates In-Memory Sorting: Because B-tree indexes maintain pre-sorted order, Postgres walks directly down the matching 
# index entries in created_at DESC order, stripping the costly sorting step completely.
# Sub-Millisecond Execution (Early Termination): Combined with [:20] (LIMIT 20), PostgreSQL stops scanning as soon as it hits 20 matching index nodes, keeping execution fast regardless of table growth beyond 200,000 rows 

# Before the index, the query would have to scan all rows matching the equality filters, sort them in memory, and then return the top 20.
# After the index, Postgres can directly traverse the index tree to find the first 20 matching rows in sorted order, eliminating the need for a full table scan and in-memory sort. This drastically reduces execution time from seconds to milliseconds, even as the table grows to hundreds of thousands of rows.


# (Q6) 
# [1] Celery Logs: Look through the logs Prior to the time of the CPU spike, for any recurring error messages, warnings, or stack traces that indicate a specific task or operation is failing repeatedly.
# This can help pinpoint the root cause of the CPU spike.
# Why: If a specific task is failing and being retried in a tight loop, it can cause high CPU usage. Identifying the task, its id and the error can help fix the underlying issue.
# #[2] Django Codebase: Look through the code for any task configured to execute by 4 a.m or prior to that time 
# why: : A sudden, isolated spike at 4:00 AM strongly points to an automated batch job, daily report generation, data cleanup, or synchronization task rather than organic user traffic is scheduled to run at that time. Reviewing the codebase for any scheduled tasks or cron jobs set to execute around 4 a.m can help identify the culprit.
# [3] Django codebase: Any task i suspect from the above checks, I would look into their implementation to see if they are performing any expensive operations (e.g. large database queries, external API calls, or heavy computations) that could be optimized or batched to reduce CPU load.


#(Q7)
# 1. Weak & Predictable Token Generation
# Risk: random.randint(1000, 9999) generates a 4-digit pseudo-random code with only 10,000 combinations, making it trivial to brute-force or predictions.
#  Fix: Use cryptographically secure tokens via Python's secrets module or Django's default_token_generator.make_token(user).

# 2. Data Leakage via 404 Responses
# Risk: Returning 404 No account found exposes which email addresses exist in your database to attackers scraping the endpoint.
# Fix: Always return 200 OK with a generic message ("If an account with that email exists, a password reset email has been sent") regardless of database match.

# 3. Plaintext Token Storage
# Risk: user.reset_token = token writes raw tokens directly to the database; a database breach exposes active tokens.
# Fix: Store a salted hash (e.g., SHA-256) of the token instead of raw text, or use signed stateless tokens like TimestampSigner.

# 4. Missing Rate Limiting
# Risk: No rate limiting allows attackers to brute-force reset tokens or spam the endpoint.
# Fix: Implement rate limiting (e.g., 5 requests per hour per IP or user) using Django Ratelimit or DRF throttling classes.

# 5. Missing Token Expiration & Invalidation
# Risk: Tokens never expire or invalidate, allowing compromised reset tokens to be reused indefinitely.
# Fix: Include a reset_token_created_at timestamp field to check for expiration (e.g., 15-minute window) or use time-bound signed tokens.

# 6. Unvalidated Input Payload
#     Risk: Reading request.data.get('email') without structure or email format validation permits malformed data into database queries.
#     Fix: Validate incoming payloads using a DRF serializer with serializers.EmailField().


#(Q8)

import logging
from datetime import timedelta

from django.core.management.base import BaseCommand
from django.db import transaction
from django.db.models import Count
from django.utils import timezone

from rewards.models import Reward

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Audit claimed rewards older than 7 days and optionally expire them."

    def add_arguments(self, parser):
        parser.add_argument(
            "--fix",
            action="store_true",
            help="Mark stale claimed rewards as expired and set expires_at timestamp.",
        )

    def handle(self, *args, **options):
        is_fix_mode = options["fix"]
        cutoff_date = timezone.now() - timedelta(days=7)

        # 1. Query stale claimed rewards
        stale_rewards = Reward.objects.filter(
            status="claimed",
            claimed_at__lt=cutoff_date,
        )

        # 2. Database-level count and aggregation (no loading rows into Python RAM)
        total_found = stale_rewards.count()
        breakdown = (
            stale_rewards.values("reward_type")
            .annotate(total=Count("id"))
            .order_by("-total")
        )

        self.stdout.write(
            self.style.MIGRATE_HEADING("=== Stale Rewards Audit Summary ===")
        )
        self.stdout.write(f"Total stale claimed rewards found: {total_found}")

        if total_found == 0:
            self.stdout.write(self.style.SUCCESS("No stale rewards found. Exiting."))
            return

        self.stdout.write("Breakdown by reward_type:")
        for entry in breakdown:
            self.stdout.write(f"  - {entry['reward_type']}: {entry['total']}")

        # 4. Safe dry run check
        if not is_fix_mode:
            self.stdout.write(
                self.style.WARNING(
                    "\n[DRY RUN] No database changes were made. Run with '--fix' to expire these rewards."
                )
            )
            return

        # 3 & 5. Bulk update with atomic transaction & Python logger
        now = timezone.now()

        with transaction.atomic():
            # Extract IDs before bulk updating for accurate logging
            expired_ids = list(stale_rewards.values_list("id", flat=True))

            # Single SQL UPDATE statement (eliminates N+1 .save() calls)
            stale_rewards.update(status="expired", expires_at=now)

            # Log each expired ID via Python logging module
            for reward_id in expired_ids:
                logger.info("Reward ID %s marked as expired.", reward_id)

        self.stdout.write(
            self.style.SUCCESS(
                f"\nSuccessfully expired {len(expired_ids)} stale reward(s)."
            )
        )