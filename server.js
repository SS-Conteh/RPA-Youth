require("dotenv").config();
const express = require("express");
const mongoose = require("mongoose");
// Speed layer (response cache, auth cache, warm-up). Must hook Mongoose BEFORE
// the models below are compiled so every write keeps the cache fresh.
const perf = require("./perf-cache");
perf.install(mongoose);
const cors = require("cors");
const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");
const path = require("path");
const multer = require("multer");
const fs = require("fs");
const cloudinary = require("cloudinary").v2;
const crypto = require("crypto");
const cron = require("node-cron");

// ========== CLOUDINARY CONFIGURATION ==========
cloudinary.config({
  cloud_name: process.env.CLOUDINARY_CLOUD_NAME,
  api_key: process.env.CLOUDINARY_API_KEY,
  api_secret: process.env.CLOUDINARY_API_SECRET,
});

const compression = require("compression");

const app = express();

// Web Push (VAPID credentials, sending, pruning) lives in push-service.js.
const { createPushService } = require("./push-service");
const VAPID_PUBLIC_KEY = process.env.VAPID_PUBLIC_KEY;

// ========== MIDDLEWARE ==========
// Gzip/brotli compress all responses — reduces payload size 60-80% for JSON
// level 4 is ~2x cheaper than the default 6; cached responses are pre-gzipped
// once and bypass this entirely.
app.set("etag", false); // hashing multi-MB JSON bodies on every call burned CPU
app.use(compression({ level: 4 }));

// Log any request slower than 2s (path, time, response size) so slow endpoints show up in Render's logs.
app.use((req, res, next) => {
  const started = Date.now();
  res.on("finish", () => {
    const ms = Date.now() - started;
    if (ms > 2000)
      console.warn(
        `🐢 SLOW ${req.method} ${String(req.originalUrl).slice(0, 140)} ${ms}ms status=${res.statusCode} bytes=${res.getHeader("content-length") || "chunked"} cache=${res.getHeader("x-cache") || "-"}`,
      );
  });
  next();
});
const allowedOrigins = new Set([
  "http://localhost:3000",
  "http://127.0.0.1:5500",
  "http://localhost:5500",
  "http://localhost:5000",
  "https://mor-fellowship.vercel.app",
  "https://mor-fellowship-55j173cki-ss-conteh.vercel.app",
  "http://localhost",
  "capacitor://localhost",
  ...(process.env.FRONTEND_URL
    ? [process.env.FRONTEND_URL.replace(/\/$/, "")]
    : []),
]);

app.use(
  cors({
    origin(origin, callback) {
      // Non-browser requests (health checks, curl, server-to-server) have no Origin.
      if (!origin || allowedOrigins.has(origin.replace(/\/$/, "")))
        return callback(null, true);
      return callback(new Error("CORS origin not allowed"));
    },
    credentials: true,
  }),
);
app.use(express.json({ limit: "2mb" }));
app.use(express.static(path.join(__dirname, "../frontend")));

// ── Event-driven membership status evaluation ───────────────────────────────
// Whenever attendance is saved (register, edit, QR scan) re-run the status
// engine shortly afterwards for the quarter(s) that were touched. The engine is
// idempotent: a First Timer moves after 3 attendances, everyone else only once
// 12 fellowship weeks are marked, and each member moves at most once per quarter.
const _statusEvalQuarters = new Set();
let _statusEvalTimer = null;
let _statusEvalRunning = false;
function scheduleStatusEvaluation(dateLike) {
  try {
    const d = dateLike ? new Date(dateLike) : new Date();
    _statusEvalQuarters.add((isNaN(d) ? new Date() : d).toISOString());
  } catch (_) {
    _statusEvalQuarters.add(new Date().toISOString());
  }
  clearTimeout(_statusEvalTimer);
  _statusEvalTimer = setTimeout(async function flush() {
    if (_statusEvalRunning) {
      _statusEvalTimer = setTimeout(flush, 5000);
      return;
    }
    _statusEvalRunning = true;
    const seen = new Set();
    const dates = [..._statusEvalQuarters];
    _statusEvalQuarters.clear();
    try {
      for (const iso of dates) {
        const d = new Date(iso);
        const label = getQuarterLabel(d);
        if (seen.has(label)) continue;
        seen.add(label);
        await runQuarterlyStatusUpdate(d);
      }
    } catch (e) {
      console.error("Status evaluation error:", e.message);
    } finally {
      _statusEvalRunning = false;
    }
  }, 8000);
}
app.use("/api", (req, res, next) => {
  if (
    (req.method === "POST" || req.method === "PUT" || req.method === "PATCH") &&
    /^\/(attendance(\/(?!reset)|$)|qr\/scan)/.test(req.path)
  ) {
    const when = req.body && req.body.date;
    res.on("finish", () => {
      if (res.statusCode < 400) scheduleStatusEvaluation(when);
    });
  }
  next();
});

// ========== DATABASE MODELS ==========

const MEMBERSHIP_STATUSES = [
  "First Timer",
  "Inconsistent",
  "Semi-Consistent",
  "Consistent",
  "Intense",
  "Leader",
];

/** Normalize membership status: legacy "Intense Leader" → "Intense" */
function normalizeMembershipStatus(status) {
  if (status == null || status === "") return status;
  if (status === "Intense Leader" || status === "Intense Leaders")
    return "Intense";
  return status;
}

// User Model
const UserSchema = new mongoose.Schema({
  fullName: { type: String, required: true },
  phoneNumber: { type: String, required: true, unique: true },
  password: { type: String, required: true },
  role: {
    type: String,
    enum: [
      "Head Shepherd",
      "Branch Head Shepherd",
      "Group Leader",
      "CBS Coordinator",
      "Evangelism Coordinator",
      "Member",
      "System Admin",
    ],
    default: "Member",
  },
  branch: { type: String, default: "MOR Head Quarter" },
  group: { type: String, default: null },
  profilePhoto: { type: String, default: "" },
  dateOfBirth: Date,
  gender: String,
  address: String,
  occupation: String,
  school: String,
  church: String,
  cbsLocation: String,
  membershipStatus: {
    type: String,
    enum: MEMBERSHIP_STATUSES,
    default: "First Timer",
  },
  approvalStatus: {
    type: String,
    enum: ["pending", "approved", "rejected"],
    default: "pending",
  },
  approvedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  approvedAt: { type: Date, default: null },
  isSteward: { type: Boolean, default: false },
  stewardSince: Date,
  isCBSLeader: { type: Boolean, default: false },
  assignedCBSLocation: { type: String, default: null },
  isGroupLeader: { type: Boolean, default: false },
  isHeadShepherd: { type: Boolean, default: false },
  isSystemAdmin: { type: Boolean, default: false },
  isBranchShepherd: { type: Boolean, default: false },
  assignedMembers: [{ type: mongoose.Schema.Types.ObjectId, ref: "Member" }],
  assignedTo: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  assignedToName: { type: String, default: null },
  createdAt: { type: Date, default: Date.now },
  lastLogin: Date,
});

// Member Model
const MemberSchema = new mongoose.Schema({
  fullName: { type: String, required: true },
  phoneNumber: { type: String, required: true, unique: true },
  // true when the member was imported without a phone (phoneNumber is a NOPHONE-… placeholder)
  phoneMissing: { type: Boolean, default: false },
  email: String,
  profilePhoto: { type: String, default: "" },
  dateOfBirth: Date,
  gender: String,
  address: String,
  occupation: String,
  school: String,
  church: String,
  branch: { type: String, default: "MOR Head Quarter" },
  group: { type: String, default: null },
  cbsLocation: String,
  membershipStatus: {
    type: String,
    enum: MEMBERSHIP_STATUSES,
    default: "First Timer",
  },
  approvalStatus: {
    type: String,
    enum: ["pending", "approved", "rejected"],
    default: "pending",
  },
  approvedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  approvedAt: { type: Date, default: null },
  // ── FIX #3: Added role field to Member model ──
  role: {
    type: String,
    enum: [
      "Head Shepherd",
      "Branch Head Shepherd",
      "Group Leader",
      "CBS Coordinator",
      "Evangelism Coordinator",
      "Member",
    ],
    default: "Member",
  },
  isSteward: { type: Boolean, default: false },
  stewardSince: Date,
  isCBSLeader: { type: Boolean, default: false },
  assignedCBSLocation: { type: String, default: null },
  isGroupLeader: { type: Boolean, default: false },
  isBranchShepherd: { type: Boolean, default: false },
  assignedTo: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  assignedToName: { type: String, default: null },
  addedBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  addedByName: String,
  // Inactive / soft-remove from group (approved delete request)
  isInactive: { type: Boolean, default: false },
  previousGroup: { type: String, default: null },
  inactiveReason: { type: String, default: null },
  inactiveAt: { type: Date, default: null },
  inactiveBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  createdAt: { type: Date, default: Date.now },
  updatedAt: { type: Date, default: Date.now },
});

// Attendance Model
const AttendanceSchema = new mongoose.Schema({
  type: {
    type: String,
    enum: ["fellowship", "cbs", "evangelism", "seminar"],
    required: true,
  },
  branch: { type: String, default: null },
  group: { type: String, default: null },
  cbsLocation: String,
  date: { type: Date, required: true },
  records: [
    {
      memberId: { type: mongoose.Schema.Types.ObjectId, ref: "Member" },
      memberName: String,
      status: { type: String, enum: ["present", "absent"], default: "absent" },
      checkInTime: Date,
      scanMethod: { type: String, enum: ["manual", "qr"], default: "manual" },
    },
  ],
  stats: { total: Number, present: Number, absent: Number, percentage: Number },
  topic: { type: String, default: null }, // CBS (or other) session topic covered
  recordedBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  recordedByName: String,
  createdAt: { type: Date, default: Date.now },
});

// Group Model
const GroupSchema = new mongoose.Schema({
  name: { type: String, required: true, unique: true },
  branch: { type: String, default: "MOR Head Quarter" },
  leader: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  leaderName: String,
  leaderPhone: String,
  assistantLeader: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  assistantLeaderName: String,
  assistantLeaderPhone: String,
  memberCount: { type: Number, default: 0 },
  stewardCount: { type: Number, default: 0 },
  intenseLeaderCount: { type: Number, default: 0 },
  consistentCount: { type: Number, default: 0 },
  semiConsistentCount: { type: Number, default: 0 },
  inconsistentCount: { type: Number, default: 0 },
  firstTimerCount: { type: Number, default: 0 },
  description: String,
  isActive: { type: Boolean, default: true },
  createdAt: { type: Date, default: Date.now },
});

// CBS Location Model
const CBSLocationSchema = new mongoose.Schema({
  name: { type: String, required: true, unique: true },
  branch: { type: String, default: "MOR Head Quarter" },
  leader: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  leaderName: String,
  leaderPhone: String,
  associatedGroups: [{ type: String }],
  memberCount: { type: Number, default: 0 },
  status: {
    type: String,
    enum: ["Active", "Pending", "Inactive"],
    default: "Pending",
  },
  createdAt: { type: Date, default: Date.now },
});

// Branch Model
const BranchSchema = new mongoose.Schema({
  name: { type: String, required: true, unique: true },
  headShepherd: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  headShepherdName: { type: String, default: null },
  headShepherdPhone: { type: String, default: null },
  memberCount: { type: Number, default: 0 },
  groupCount: { type: Number, default: 0 },
  description: String,
  isActive: { type: Boolean, default: true },
  createdAt: { type: Date, default: Date.now },
});

// QR Session Model
const QRSessionSchema = new mongoose.Schema({
  token: { type: String, required: true, unique: true },
  type: {
    type: String,
    enum: ["fellowship", "cbs", "evangelism"],
    required: true,
  },
  branch: { type: String, default: "MOR Head Quarter" },
  group: String,
  cbsLocation: String,
  date: { type: Date, required: true },
  expiresAt: { type: Date, required: true },
  createdBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  createdByName: String,
  isActive: { type: Boolean, default: true },
  scans: [
    {
      memberId: { type: mongoose.Schema.Types.ObjectId, ref: "Member" },
      memberName: String,
      group: String,
      branch: { type: String, default: "MOR Head Quarter" },
      membershipStatus: String,
      scanTime: { type: Date, default: Date.now },
      timing: { type: String, enum: ["on_time", "late"], default: "on_time" },
    },
  ],
  createdAt: { type: Date, default: Date.now },
});

// Follow-up Assignment Model
const AssignmentSchema = new mongoose.Schema({
  assignedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    required: true,
  },
  assignedByName: String,
  assignedTo: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    required: true,
  },
  assignedToName: String,
  assignedToRole: String,
  assignedToStatus: String,
  member: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "Member",
    required: true,
  },
  memberName: String,
  memberPhone: String,
  memberStatus: String,
  group: String,
  branch: { type: String, default: "MOR Head Quarter" },
  notes: String,
  createdAt: { type: Date, default: Date.now },
});

// Report Model
const ReportSchema = new mongoose.Schema({
  title: { type: String, required: true },
  type: {
    type: String,
    enum: ["weekly", "monthly", "quarterly", "manual", "inconsistency", "auto"],
    required: true,
  },
  scope: {
    type: String,
    enum: ["general", "group", "branch"],
    default: "general",
  },
  targetGroup: String,
  targetBranch: String,
  sentTo: [
    { userId: mongoose.Schema.Types.ObjectId, name: String, role: String },
  ],
  sentBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  sentByName: String,
  body: String,
  data: mongoose.Schema.Types.Mixed,
  period: { start: Date, end: Date },
  isRead: { type: Boolean, default: false },
  readBy: [{ type: mongoose.Schema.Types.ObjectId, ref: "User" }],
  createdAt: { type: Date, default: Date.now },
});

// Notification Schedule Model
const NotifScheduleSchema = new mongoose.Schema({
  title: { type: String, required: true, trim: true },
  message: { type: String, required: true, trim: true },
  activityType: {
    type: String,
    enum: ["fellowship", "cbs", "evangelism", "seminar", "camp", "general"],
    default: "general",
  },
  // New flexible weekly reminder schedule. Times are stored as HH:mm in UTC.
  daysOfWeek: { type: [Number], default: [] },
  times: { type: [String], default: [] },
  // Kept for compatibility with older scheduled reminders.
  schedule: {
    dayOfWeek: Number,
    weekPattern: {
      type: String,
      enum: ["every", "first", "second", "third", "fourth", "last"],
      default: "every",
    },
    month: Number,
    hourUTC: { type: Number, default: 8 },
  },
  isActive: { type: Boolean, default: true },
  targetScope: {
    type: String,
    enum: ["all", "group", "branch"],
    default: "all",
  },
  targetGroup: String,
  targetBranch: String,
  lastSent: Date,
  lastSentKey: { type: String, default: "" },
  createdBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  createdAt: { type: Date, default: Date.now },
});

// Notification Model
const NotificationSchema = new mongoose.Schema({
  title: { type: String, required: true },
  message: { type: String, required: true },
  type: {
    type: String,
    enum: ["general", "group", "personal", "report", "reminder"],
    default: "general",
  },
  targetGroup: String,
  targetBranch: String,
  targetUser: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  sentBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  sentByName: String,
  sentByRole: String,
  readBy: [{ type: mongoose.Schema.Types.ObjectId, ref: "User" }],
  deletedBy: [{ type: mongoose.Schema.Types.ObjectId, ref: "User" }],
  isUrgent: { type: Boolean, default: false },
  createdAt: { type: Date, default: Date.now },
});

const PushSubscriptionSchema = new mongoose.Schema({
  user: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    required: true,
    index: true,
  },
  endpoint: { type: String, required: true, unique: true },
  keys: {
    p256dh: { type: String, required: true },
    auth: { type: String, required: true },
  },
  userAgent: String,
  lastSuccessAt: Date,
  lastFailureAt: Date,
  lastError: String,
  failCount: { type: Number, default: 0 },
  createdAt: { type: Date, default: Date.now },
  updatedAt: { type: Date, default: Date.now },
});

// Activity Log Model
const ActivityLogSchema = new mongoose.Schema({
  action: { type: String, required: true },
  user: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  userName: String,
  userRole: String,
  userPhoto: { type: String, default: "" },
  branch: { type: String, default: null },
  details: String,
  ipAddress: String,
  createdAt: { type: Date, default: Date.now },
});

// Media Model
const MediaSchema = new mongoose.Schema({
  title: { type: String, required: true },
  type: {
    type: String,
    enum: ["audio", "video", "doc", "image"],
    required: true,
  },
  description: String,
  fileName: String,
  filePath: String,
  fileSize: Number,
  mimeType: String,
  branch: { type: String, default: null },
  uploadedBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  uploadedByName: String,
  createdAt: { type: Date, default: Date.now },
});

// ========== DATABASE INDEXES (critical for query performance) ==========
// These ensure MongoDB can satisfy queries without full collection scans.
// MongoDB only creates an index if it doesn't already exist (idempotent).
UserSchema.index({ phoneNumber: 1 });
UserSchema.index({ role: 1 });
UserSchema.index({ group: 1 });
UserSchema.index({ branch: 1 });
UserSchema.index({ approvalStatus: 1 }); // /approvals/pending scanned every user

MemberSchema.index({ phoneNumber: 1 });
MemberSchema.index({ group: 1 });
MemberSchema.index({ branch: 1 });
MemberSchema.index({ membershipStatus: 1 });
MemberSchema.index({ isSteward: 1 });
MemberSchema.index({ group: 1, branch: 1 });
MemberSchema.index({ assignedTo: 1 });
MemberSchema.index({ createdAt: -1 });
MemberSchema.index({ isInactive: 1 });
MemberSchema.index({ isInactive: 1, previousGroup: 1 });
MemberSchema.index({ isInactive: 1, branch: 1 });
MemberSchema.index({ cbsLocation: 1 });
MemberSchema.index({ fullName: 1 });
MemberSchema.index({ isInactive: 1, inactiveAt: -1 });

AttendanceSchema.index({ type: 1, date: -1 });
AttendanceSchema.index({ group: 1, type: 1, date: -1 });
AttendanceSchema.index({ branch: 1, type: 1, date: -1 });
AttendanceSchema.index({ cbsLocation: 1, type: 1, date: -1 });
AttendanceSchema.index({ "records.memberId": 1 });
AttendanceSchema.index({ date: -1 });
AttendanceSchema.index({ branch: 1, date: -1 });
AttendanceSchema.index({ group: 1, date: -1 });
// A member's own register is found via records.memberId OR records.memberName;
// without this second index the $or forced a scan of every session.
AttendanceSchema.index({ "records.memberName": 1 });

GroupSchema.index({ branch: 1 });
GroupSchema.index({ name: 1 });

CBSLocationSchema.index({ branch: 1 });

QRSessionSchema.index({ token: 1 });
QRSessionSchema.index({ branch: 1, createdAt: -1 });
QRSessionSchema.index({ group: 1, type: 1, date: -1 });
QRSessionSchema.index({ "scans.group": 1 });

AssignmentSchema.index({ group: 1 });
AssignmentSchema.index({ branch: 1 });
AssignmentSchema.index({ assignedTo: 1 });
AssignmentSchema.index({ member: 1 });

ReportSchema.index({ targetGroup: 1, createdAt: -1 });
ReportSchema.index({ targetBranch: 1, createdAt: -1 });
ReportSchema.index({ scope: 1, createdAt: -1 });

NotificationSchema.index({ type: 1, targetGroup: 1, createdAt: -1 });
NotificationSchema.index({ targetBranch: 1, createdAt: -1 });
NotificationSchema.index({ targetUser: 1, createdAt: -1 });
NotificationSchema.index({ sentBy: 1 });

ActivityLogSchema.index({ branch: 1, createdAt: -1 });
ActivityLogSchema.index({ createdAt: -1 });

// Note: StatusUpdateSchema and StatusChangeLogSchema indexes are defined
// after those schemas are declared (further below), since they are defined later in the file.

// Create Models
const User = mongoose.model("User", UserSchema);
const Member = mongoose.model("Member", MemberSchema);
const Attendance = mongoose.model("Attendance", AttendanceSchema);
const Group = mongoose.model("Group", GroupSchema);
const CBSLocation = mongoose.model("CBSLocation", CBSLocationSchema);
const Branch = mongoose.model("Branch", BranchSchema);

// Performance criteria: the targets the Head Shepherd expects groups / CBS
// locations to meet every quarter. One document (key "global"); an empty
// target is stored as null = "no target set".
const criteriaTargets = () => ({
  perSession: { type: Number, default: null }, // min members at EVERY session
  perQuarter: { type: Number, default: null }, // members expected over the full quarter
  weeklyAvgScore: { type: Number, default: null }, // expected weekly average (%)
  quarterlyAvgScore: { type: Number, default: null }, // expected quarterly average (%)
});
const CriteriaSchema = new mongoose.Schema({
  key: { type: String, default: "global", unique: true },
  fellowship: criteriaTargets(),
  cbs: criteriaTargets(), // applies to all groups AND all CBS locations
  evangelism: criteriaTargets(),
  // How many fellowship attendances a First Timer needs before auto-promoting to Inconsistent
  firstTimerMinAttendance: { type: Number, default: 3, min: 1, max: 12 },
  updatedBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  updatedByName: String,
  updatedAt: Date,
});
const Criteria = mongoose.model("Criteria", CriteriaSchema);
const QRSession = mongoose.model("QRSession", QRSessionSchema);
const Assignment = mongoose.model("Assignment", AssignmentSchema);
const Report = mongoose.model("Report", ReportSchema);
const NotifSchedule = mongoose.model("NotifSchedule", NotifScheduleSchema);
const Notification = mongoose.model("Notification", NotificationSchema);
const PushSubscription = mongoose.model(
  "PushSubscription",
  PushSubscriptionSchema,
);
const ActivityLog = mongoose.model("ActivityLog", ActivityLogSchema);
const Media = mongoose.model("Media", MediaSchema);

// Delete Request Model — Group Leader requests removal from group; shepherds approve
const DeleteRequestSchema = new mongoose.Schema({
  member: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "Member",
    required: true,
  },
  memberName: { type: String, required: true },
  phoneNumber: { type: String, default: "" },
  group: { type: String, required: true },
  branch: { type: String, default: "MOR Head Quarter" },
  reason: { type: String, required: true },
  requestedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    required: true,
  },
  requestedByName: { type: String, required: true },
  status: {
    type: String,
    enum: ["pending", "approved", "cancelled"],
    default: "pending",
  },
  reviewedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    default: null,
  },
  reviewedByName: { type: String, default: null },
  reviewedAt: { type: Date, default: null },
  createdAt: { type: Date, default: Date.now },
});
DeleteRequestSchema.index({ status: 1, branch: 1, createdAt: -1 });
DeleteRequestSchema.index({ member: 1, status: 1 });
const DeleteRequest = mongoose.model("DeleteRequest", DeleteRequestSchema);
// FollowUp Chat Model
const FollowUpChatSchema = new mongoose.Schema({
  assignmentId: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "Assignment",
    required: true,
  },
  fromMemberId: { type: mongoose.Schema.Types.ObjectId, required: true },
  fromName: { type: String, required: true },
  fromRole: { type: String, default: "Member" }, // "Leader","Steward","Member"
  toMemberId: { type: mongoose.Schema.Types.ObjectId, required: true },
  toName: { type: String },
  message: { type: String, required: true },
  readBy: [{ type: mongoose.Schema.Types.ObjectId }],
  createdAt: { type: Date, default: Date.now },
});
const FollowUpChat = mongoose.model("FollowUpChat", FollowUpChatSchema);
FollowUpChatSchema.index({ assignmentId: 1, createdAt: 1 });
FollowUpChatSchema.index({ toMemberId: 1 });
FollowUpChatSchema.index({ toName: 1 });

// Bulk Import Log Model — tracks every excel upload by group leaders
const BulkImportSchema = new mongoose.Schema({
  uploadedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "User",
    required: true,
  },
  uploadedByName: { type: String, required: true },
  group: { type: String, required: true },
  branch: { type: String, default: "MOR Head Quarter" },
  fileName: { type: String, required: true },
  totalRows: { type: Number, default: 0 },
  successCount: { type: Number, default: 0 },
  skippedCount: { type: Number, default: 0 },
  skippedDetails: [
    { row: Number, phone: String, name: String, reason: String },
  ],
  createdAt: { type: Date, default: Date.now },
});
const BulkImport = mongoose.model("BulkImport", BulkImportSchema);

// ========== STATUS UPDATE MODEL ==========
// Tracks every automatic or pending status change
const StatusUpdateSchema = new mongoose.Schema({
  memberId: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "Member",
    required: true,
  },
  memberName: { type: String, required: true },
  memberPhone: String,
  group: String,
  branch: { type: String, default: "MOR Head Quarter" },
  fromStatus: { type: String, required: true },
  toStatus: { type: String, required: true },
  direction: { type: String, enum: ["up", "down"], required: true },
  attendancePct: { type: Number, required: true }, // e.g. 66.7
  attended: { type: Number, required: true },
  totalSessions: { type: Number, required: true }, // always 12 (weeks used for % / status)
  // "first-timer-3" = First Timer reached 3 attendances (mid-quarter)
  // "quarterly"     = the one 12-week evaluation for this member + quarter
  trigger: {
    type: String,
    enum: ["first-timer-3", "quarterly"],
    default: "quarterly",
  },
  quarter: { type: String, required: true }, // "Q1 2025"
  // "auto"    = applied immediately (no approval needed)
  // "pending" = needs group leader approval (Consistent→Intense, Intense→Leader,
  //             Leader→Intense, Intense→Consistent)
  status: {
    type: String,
    enum: ["auto", "pending", "approved", "rejected"],
    default: "auto",
  },
  reviewedBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  reviewedByName: String,
  reviewedAt: Date,
  rejectionNote: String,
  appliedAt: Date,
  createdAt: { type: Date, default: Date.now },
});
const StatusUpdate = mongoose.model("StatusUpdate", StatusUpdateSchema);
StatusUpdateSchema.index({ group: 1, quarter: 1 });
StatusUpdateSchema.index({ branch: 1, quarter: 1 });
StatusUpdateSchema.index({ memberId: 1, quarter: 1 });
StatusUpdateSchema.index({ status: 1, quarter: 1 });

// ── Status Change Log — permanent audit trail of every status change ──────────
// Written on: auto-engine runs, GL approve/reject, manual PUT /members/:id edits
const StatusChangeLogSchema = new mongoose.Schema({
  memberId: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "Member",
    required: true,
  },
  memberName: { type: String, required: true },
  memberPhone: String,
  group: String,
  branch: { type: String, default: "MOR Head Quarter" },
  fromStatus: { type: String, required: true },
  toStatus: { type: String, required: true },
  direction: {
    type: String,
    enum: ["up", "down", "manual", "none"],
    required: true,
  },
  attendancePct: Number,
  attended: Number,
  totalSessions: Number,
  quarter: { type: String, required: true },
  changeType: {
    type: String,
    enum: ["auto", "approved", "manual"],
    required: true,
  },
  changedBy: { type: mongoose.Schema.Types.ObjectId, ref: "User" },
  changedByName: String,
  statusUpdateRef: {
    type: mongoose.Schema.Types.ObjectId,
    ref: "StatusUpdate",
  },
  loggedAt: { type: Date, default: Date.now },
});
StatusChangeLogSchema.index({ quarter: 1, group: 1 });
StatusChangeLogSchema.index({ memberId: 1, quarter: 1 });
const StatusChangeLog = mongoose.model(
  "StatusChangeLog",
  StatusChangeLogSchema,
);

// Helper: write one log entry (fire-and-forget safe)
async function writeStatusLog({
  memberId,
  memberName,
  memberPhone,
  group,
  branch,
  fromStatus,
  toStatus,
  direction,
  attendancePct,
  attended,
  totalSessions,
  quarter,
  changeType,
  changedBy,
  changedByName,
  statusUpdateRef,
}) {
  try {
    await StatusChangeLog.create({
      memberId,
      memberName,
      memberPhone,
      group,
      branch: branch || "MOR Head Quarter",
      fromStatus,
      toStatus,
      direction,
      attendancePct,
      attended,
      totalSessions,
      quarter,
      changeType,
      changedBy: changedBy || null,
      changedByName: changedByName || null,
      statusUpdateRef: statusUpdateRef || null,
    });
  } catch (e) {
    console.error("StatusChangeLog write error:", e.message);
  }
}

// Helper: get current quarter label
function currentQuarterLabel(d = new Date()) {
  const q = Math.floor(d.getMonth() / 3) + 1;
  return `Q${q} ${d.getFullYear()}`;
}

// Phone numbers typed by hand: strip spaces / dashes / brackets, keep a leading +.
// (Deliberately no length restriction — only uniqueness is enforced.)
/**
 * Birthdays are stored WITHOUT a real year (only day + month matter, and the
 * year is never shown or collected anywhere). Everything is normalised to the
 * placeholder year 2000 (a leap year, so 29 Feb is valid).
 * Accepts "MM-DD", "--MM-DD", "YYYY-MM-DD", ISO strings and Dates; any year is dropped.
 */
const BIRTHDAY_PLACEHOLDER_YEAR = 2000;
function normalizeBirthday(value) {
  if (value == null || value === "") return null;
  let month;
  let day;
  const text = typeof value === "string" ? value.trim() : null;
  const md = text && text.match(/^(?:--)?(\d{1,2})-(\d{1,2})$/);
  if (md) {
    month = Number(md[1]);
    day = Number(md[2]);
  } else {
    const parsed = new Date(value);
    if (Number.isNaN(parsed.getTime())) return null;
    month = parsed.getUTCMonth() + 1;
    day = parsed.getUTCDate();
  }
  const out = new Date(Date.UTC(BIRTHDAY_PLACEHOLDER_YEAR, month - 1, day));
  if (out.getUTCMonth() !== month - 1 || out.getUTCDate() !== day) return null; // e.g. 31 Apr
  return out;
}

function cleanPhoneInput(raw) {
  return String(raw == null ? "" : raw)
    .replace(/[\s\-().]/g, "")
    .trim();
}

// ========== AUTH MIDDLEWARE ==========
const authMiddleware = async (req, res, next) => {
  try {
    const token = req.header("Authorization")?.replace("Bearer ", "");
    if (!token) return res.status(401).json({ error: "Please authenticate" });
    const decoded = jwt.verify(token, process.env.JWT_SECRET);
    // lean() returns a plain object — ~3x faster than a full Mongoose document
    // Cached up to 60s per user and refreshed instantly after any User write.
    const user = await perf.loadUser(decoded.userId, () =>
      User.findById(decoded.userId).select("-password").lean(),
    );
    if (!user) return res.status(401).json({ error: "User not found" });
    req.user = user;
    next();
  } catch (error) {
    res.status(401).json({ error: "Invalid token" });
  }
};

// A CBS Location Leader whose role is NOT a leadership role (Group Leader, Branch /
// Head Shepherd, System Admin) is "CBS-only": they keep Member-level access and may
// additionally mark CBS attendance + generate CBS QR codes for their own location.
const LEADERSHIP_ROLES = [
  "Head Shepherd",
  "Branch Head Shepherd",
  "Group Leader",
  "System Admin",
];
const isCBSOnlyLeader = (user) =>
  !!user && user.isCBSLeader === true && !LEADERSHIP_ROLES.includes(user.role);

const roleMiddleware =
  (...roles) =>
  (req, res, next) => {
    if (!roles.includes(req.user.role))
      return res.status(403).json({ error: "Access denied" });
    next();
  };

// ========== MULTER CONFIGURATION ==========
// Profile photos: do not trust the browser/WhatsApp supplied MIME type.
// WhatsApp and some mobile browsers may send valid images as application/octet-stream,
// image/heic, or with an unusual filename. We inspect the actual file bytes below.
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 15 * 1024 * 1024 },
});

function detectImageType(buffer) {
  if (!buffer || buffer.length < 4) return null;
  const b = buffer;
  if (b[0] === 0xff && b[1] === 0xd8 && b[2] === 0xff) return "jpeg";
  if (
    b.length >= 8 &&
    b[0] === 0x89 &&
    b[1] === 0x50 &&
    b[2] === 0x4e &&
    b[3] === 0x47 &&
    b[4] === 0x0d &&
    b[5] === 0x0a &&
    b[6] === 0x1a &&
    b[7] === 0x0a
  )
    return "png";
  if (b[0] === 0x47 && b[1] === 0x49 && b[2] === 0x46 && b[3] === 0x38)
    return "gif";
  if (b[0] === 0x42 && b[1] === 0x4d) return "bmp";
  if (b[0] === 0x49 && b[1] === 0x49 && b[2] === 0x2a && b[3] === 0x00)
    return "tiff";
  if (b[0] === 0x4d && b[1] === 0x4d && b[2] === 0x00 && b[3] === 0x2a)
    return "tiff";
  if (
    b.length >= 12 &&
    b.toString("ascii", 0, 4) === "RIFF" &&
    b.toString("ascii", 8, 12) === "WEBP"
  )
    return "webp";
  // HEIC/HEIF/AVIF are ISO-BMFF files. The brand is stored at byte 8.
  if (b.length >= 12 && b.toString("ascii", 4, 8) === "ftyp") {
    const brand = b.toString("ascii", 8, 12).toLowerCase();
    if (["heic", "heix", "hevc", "hevx", "mif1", "msf1"].includes(brand))
      return "heic";
    if (["avif", "avis"].includes(brand)) return "avif";
  }
  return null;
}

function isAllowedProfileImage(file) {
  if (!file || !file.buffer) return false;
  const detected = detectImageType(file.buffer);
  if (detected) return true;
  const mime = String(file.mimetype || "").toLowerCase();
  return mime.startsWith("image/") && !mime.includes("svg");
}
const mediaUpload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 100 * 1024 * 1024 },
});
const excelUpload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 15 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    // Browsers / phones report inconsistent MIME types for spreadsheets,
    // so decide by file extension (case-insensitive).
    const ok = /\.(xlsx|xls|xlsm|csv)$/i.test(file.originalname || "");
    if (ok) return cb(null, true);
    const err = new Error(
      "Only Excel files (.xlsx / .xls) or .csv are allowed",
    );
    err.statusCode = 400;
    cb(err);
  },
});

app.use(
  "/uploads",
  express.static(path.join(__dirname, "../frontend/uploads")),
);
app.use(
  "/uploads/media",
  express.static(path.join(__dirname, "../frontend/uploads/media")),
);

// ========== DATABASE CONNECTION ==========
console.log("🔌 Connecting to MongoDB Atlas...");
// The HTTP server starts listening before MongoDB finishes connecting. Let early
// requests wait for the connection instead of failing after the default 10s.
mongoose.set("bufferTimeoutMS", 30000);
mongoose
  .connect(process.env.MONGODB_URI, {
    maxPoolSize: 10, // allow up to 10 concurrent DB connections
    minPoolSize: 2, // keep sockets warm so idle periods do not cost a reconnect
    serverSelectionTimeoutMS: 20000, // Atlas can be slow right after a cold start
    socketTimeoutMS: 45000,
  })
  .then(() => {
    console.log("✅ Connected to MongoDB Atlas!");
    initializeDatabase();
    // Heal legacy data: make sure every group has every shared session.
    // Deferred so the first user requests after a cold start get the database to
    // themselves; per-group catch-up also runs in the background on every read.
    // Status engine catch-up: evaluate the current quarter once after every start
    // (First Timers with 3+ attendances, quarters that reached 12 weeks). Idempotent.
    setTimeout(() => {
      runQuarterlyStatusUpdate(new Date()).catch((e) =>
        console.error("Status catch-up error:", e.message),
      );
    }, 45000);
    setTimeout(() => {
      syncSharedSessions()
        .then(
          (n) =>
            n && console.log(`🔁 Shared sessions created on startup: ${n}`),
        )
        .catch(() => {});
    }, 20000);
  })
  .catch((err) => {
    console.error("❌ MongoDB error:", err.message);
    process.exit(1);
  });

// ========== HELPERS ==========
async function logActivity(action, user, details = "") {
  // Fire-and-forget: never await this in a request handler — it must not slow responses
  ActivityLog.create({
    action,
    user: user?._id,
    userName: user?.fullName || "System",
    userRole: user?.role || "System",
    userPhoto: user?.profilePhoto || "",
    branch: user?.branch || null,
    details,
  }).catch(() => {});
}

/**
 * backfillAbsentForNewMember
 * ─────────────────────────────────────────────────────────────────────────────
 * When a new member registers they were obviously absent from every session
 * that was already marked before they joined.  This function injects an
 * "absent" record for them into every existing Attendance document that
 * belongs to their group / branch and does NOT already contain their entry.
 * Stats (total, absent, percentage) are recalculated accordingly.
 *
 * Called fire-and-forget from both registration routes so it never blocks
 * the HTTP response.
 */
async function backfillAbsentForNewMember(member) {
  try {
    const { _id, fullName, group, branch } = member;

    // Build a query that matches all sessions this member belongs to:
    //   • sessions saved specifically for their group
    //   • sessions saved for "All Groups" (group: null) in their branch
    //   • sessions saved across all branches (branch: null, group: null) — Head Shepherd records
    const sessionQuery = {
      $or: [
        // Their exact group (any branch)
        ...(group ? [{ group }] : []),
        // Branch-wide "All Groups" sessions
        ...(branch ? [{ group: null, branch }] : []),
        // Cross-branch "All Groups" sessions recorded by Head Shepherd
        { group: null, branch: null },
      ],
      // Only sessions that do NOT already have a record for this member
      "records.memberId": { $ne: _id },
    };

    // Safety: if no group AND no branch, nothing to backfill
    if (!group && !branch) return;

    const sessions = await Attendance.find(sessionQuery).lean();
    if (!sessions.length) return;

    for (const session of sessions) {
      // Double-check the member is not already in this session by name either
      // (handles edge-case where they were added manually before getting an _id)
      const alreadyIn = session.records.some(
        (r) =>
          (r.memberId && r.memberId.toString() === _id.toString()) ||
          r.memberName === fullName,
      );
      if (alreadyIn) continue;

      // Inject the absent record
      const newRecord = {
        memberId: _id,
        memberName: fullName,
        status: "absent",
        checkInTime: null,
        scanMethod: "manual",
      };

      const updatedRecords = [...session.records, newRecord];
      const total = updatedRecords.length;
      const present = updatedRecords.filter(
        (r) => r.status === "present",
      ).length;

      await Attendance.findByIdAndUpdate(session._id, {
        $push: { records: newRecord },
        $set: {
          "stats.total": total,
          "stats.present": present,
          "stats.absent": total - present,
          "stats.percentage":
            total > 0 ? parseFloat(((present / total) * 100).toFixed(1)) : 0,
        },
      });
    }
  } catch (err) {
    // Fire-and-forget — log but never crash the caller
    console.error("backfillAbsentForNewMember error:", err.message);
  }
}

/**
 * SHARED SESSIONS
 * ─────────────────────────────────────────────────────────────────────────────
 * A "session" is one Attendance document per (type, group, calendar day).
 * Once ANY group marks fellowship / evangelism for a day, every other active
 * group (in every branch) must also have a session for that day, with all of
 * its members marked "absent" until their own leader marks them. That is what
 * makes session counts equal across groups and lets members see sessions that
 * were started by a different group.
 *
 * CBS is location-scoped and seminars are not per-group, so they are skipped.
 */
const SHARED_SESSION_TYPES = ["fellowship", "evangelism"];
const _sessionDayKey = (d) => new Date(d).toISOString().slice(0, 10);

/**
 * createMissingGroupSessions
 * Idempotent core. For every {type, day} in `days` and every group in `groups`
 * that does not yet have a session, insert one (all members absent).
 * Returns the number of sessions created.
 */
async function createMissingGroupSessions({
  days,
  groups,
  recordedBy = null,
  recordedByName = "System (shared session)",
}) {
  if (!days.length) return 0;

  // Ensure we have a list of groups; if empty, pull from Group + Member
  if (!groups || !groups.length) {
    groups = await Group.find({ isActive: { $ne: false } })
      .select("name branch")
      .lean();
  }
  const known = new Set((groups || []).map((g) => g.name).filter(Boolean));
  const extraNames = await Member.distinct("group", {
    group: { $nin: [null, "", ...known] },
  });
  for (const name of extraNames) {
    if (name) {
      groups.push({ name, branch: null });
      known.add(name);
    }
  }
  if (!groups.length) return 0;

  const names = groups.map((g) => g.name).filter(Boolean);
  const dayStarts = days.map((d) => new Date(d.day + "T00:00:00.000Z"));
  const minDay = new Date(Math.min(...dayStarts));
  const maxDay = new Date(Math.max(...dayStarts));
  maxDay.setUTCDate(maxDay.getUTCDate() + 1);

  // One query: which (type, group, day) combinations already exist?
  const existingDocs = await Attendance.find({
    type: { $in: SHARED_SESSION_TYPES },
    group: { $in: names },
    date: { $gte: minDay, $lt: maxDay },
  })
    .select("type group date")
    .lean();
  const have = new Set(
    existingDocs.map((a) => `${a.type}|${a.group}|${_sessionDayKey(a.date)}`),
  );

  // One query: members of all target groups
  const members = await Member.find({ group: { $in: names } })
    .select("_id fullName group")
    .lean();
  const byGroup = {};
  members.forEach((m) => {
    (byGroup[m.group] = byGroup[m.group] || []).push(m);
  });

  const toInsert = [];
  for (const g of groups) {
    if (!g.name) continue;
    const groupMembers = byGroup[g.name] || [];
    for (const d of days) {
      if (have.has(`${d.type}|${g.name}|${d.day}`)) continue;
      const records = groupMembers.map((m) => ({
        memberId: m._id,
        memberName: m.fullName,
        status: "absent",
        checkInTime: null,
        scanMethod: "manual",
      }));
      toInsert.push({
        type: d.type,
        group: g.name,
        branch: g.branch || null,
        date: new Date(d.day + "T00:00:00.000Z"),
        records,
        stats: {
          total: records.length,
          present: 0,
          absent: records.length,
          percentage: 0,
        },
        recordedBy,
        recordedByName,
      });
    }
  }
  if (!toInsert.length) return 0;
  try {
    await Attendance.insertMany(toInsert, { ordered: false });
  } catch (err) {
    // ordered:false keeps going past individual failures — log and carry on
    console.error("createMissingGroupSessions insertMany:", err.message);
  }
  return toInsert.length;
}

/**
 * propagateSharedSessionToAllGroups
 * PUSH: a group just started a session → give every other group the same day.
 * Called from POST /api/attendance and from the QR scan route.
 */

/**
 * createMissingCBSLocationSessions
 * For a given calendar day, ensure every active CBS location has a CBS
 * Attendance document (members at that location marked absent by default).
 * Prevents date duplication and lets every location/group see the shared day.
 */
async function createMissingCBSLocationSessions({
  day,
  excludeLocation = null,
  recordedBy = null,
  recordedByName = "System (shared CBS session)",
}) {
  if (!day) return 0;
  const dayStart = new Date(day + "T00:00:00.000Z");
  const dayEnd = new Date(dayStart);
  dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);

  let locations = await CBSLocation.find({ status: { $ne: "Inactive" } })
    .select("name branch associatedGroups")
    .lean();
  if (!locations.length) {
    const names = await Member.distinct("cbsLocation", {
      cbsLocation: { $nin: [null, ""] },
    });
    locations = names.filter(Boolean).map((name) => ({
      name,
      branch: null,
      associatedGroups: [],
    }));
  }

  const locNames = locations
    .map((l) => l.name)
    .filter((n) => n && n !== excludeLocation);
  if (!locNames.length) return 0;

  const existing = await Attendance.find({
    type: "cbs",
    group: null,
    cbsLocation: { $in: locNames },
    date: { $gte: dayStart, $lt: dayEnd },
  })
    .select("cbsLocation")
    .lean();
  const have = new Set(existing.map((e) => e.cbsLocation));
  const missingLocs = locations.filter(
    (l) => l.name && l.name !== excludeLocation && !have.has(l.name),
  );
  if (!missingLocs.length) return 0;

  // One query for all members at missing locations
  const allMembers = await Member.find({
    cbsLocation: { $in: missingLocs.map((l) => l.name) },
  })
    .select("_id fullName group branch cbsLocation")
    .lean();
  const byLoc = {};
  for (const m of allMembers) {
    if (!byLoc[m.cbsLocation]) byLoc[m.cbsLocation] = [];
    byLoc[m.cbsLocation].push(m);
  }

  const docs = [];
  for (const loc of missingLocs) {
    const members = byLoc[loc.name] || [];
    const seen = new Set();
    const unique = [];
    for (const m of members) {
      const id = m._id.toString();
      if (seen.has(id)) continue;
      seen.add(id);
      unique.push(m);
    }
    const records = unique.map((m) => ({
      memberId: m._id,
      memberName: m.fullName,
      status: "absent",
      checkInTime: null,
      scanMethod: "manual",
    }));
    docs.push({
      type: "cbs",
      group: null,
      cbsLocation: loc.name,
      branch: loc.branch || null,
      date: dayStart,
      records,
      stats: {
        total: records.length,
        present: 0,
        absent: records.length,
        percentage: 0,
      },
      recordedBy,
      recordedByName,
    });
  }
  if (docs.length) {
    try {
      await Attendance.insertMany(docs, { ordered: false });
    } catch (err) {
      console.error(
        "createMissingCBSLocationSessions insertMany:",
        err.message,
      );
    }
  }
  return docs.length;
}

/**
 * propagateSharedCBS
 * When any CBS location marks attendance or generates QR for a date,
 * seed every other location (and mirror to ministry groups) so the date
 * is shared and not duplicated as a "new" session.
 */
async function propagateSharedCBS(sourceAttendance) {
  try {
    if (!sourceAttendance || sourceAttendance.type !== "cbs") return;
    if (!sourceAttendance.date) return;
    const day = _sessionDayKey(sourceAttendance.date);
    await createMissingCBSLocationSessions({
      day,
      excludeLocation: sourceAttendance.cbsLocation || null,
      recordedBy: sourceAttendance.recordedBy || null,
      recordedByName:
        sourceAttendance.recordedByName || "System (shared CBS session)",
    });
    // Ensure ministry-group CBS rows exist for shared date visibility (batched)
    try {
      const groups = await Group.find({ isActive: { $ne: false } })
        .select("name branch")
        .lean();
      const dayStart = new Date(day + "T00:00:00.000Z");
      const dayEnd = new Date(dayStart);
      dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);
      const groupNames = groups.map((g) => g.name).filter(Boolean);
      if (groupNames.length) {
        const existing = await Attendance.find({
          type: "cbs",
          group: { $in: groupNames },
          date: { $gte: dayStart, $lt: dayEnd },
        })
          .select("group")
          .lean();
        const have = new Set(existing.map((e) => e.group));
        const missing = groups.filter((g) => g.name && !have.has(g.name));
        if (missing.length) {
          // One member query for all missing groups
          const allMembers = await Member.find({
            group: { $in: missing.map((g) => g.name) },
          })
            .select("_id fullName group")
            .lean();
          const byG = {};
          for (const m of allMembers) {
            if (!byG[m.group]) byG[m.group] = [];
            byG[m.group].push(m);
          }
          const docs = missing.map((g) => {
            const members = byG[g.name] || [];
            const records = members.map((m) => ({
              memberId: m._id,
              memberName: m.fullName,
              status: "absent",
              checkInTime: null,
              scanMethod: "manual",
            }));
            return {
              type: "cbs",
              group: g.name,
              cbsLocation: sourceAttendance.cbsLocation || null,
              branch: g.branch || null,
              date: dayStart,
              records,
              stats: {
                total: records.length,
                present: 0,
                absent: records.length,
                percentage: 0,
              },
              recordedBy: sourceAttendance.recordedBy || null,
              recordedByName:
                sourceAttendance.recordedByName ||
                "System (shared CBS session)",
            };
          });
          if (docs.length) {
            await Attendance.insertMany(docs, { ordered: false }).catch((e) =>
              console.error("propagateSharedCBS insertMany:", e.message),
            );
          }
        }
      }
    } catch (e) {
      console.error("propagateSharedCBS group seed:", e.message);
    }
  } catch (err) {
    console.error("propagateSharedCBS error:", err.message);
  }
}

/**
 * ensurePerGroupQRSessions
 * For fellowship/evangelism: ensure every active group has its own QRSession
 * for the given type+date. CBS stays location-scoped (one session per location).
 * Returns the session that matches preferredGroup (or first created / existing).
 *
 * IMPORTANT: When ANY group leader (or shepherd) generates a QR for a type+date,
 * every other group must get its own session with its own token so each group
 * leader sees "their" QR in the list — not only the generator / head shepherd.
 */
async function ensurePerGroupQRSessions({
  type,
  date,
  cbsLocation = null,
  createdBy = null,
  createdByName = "System",
  branch = "MOR Head Quarter",
  preferredGroup = null,
}) {
  const sessionDate = new Date(date);
  // Normalize to UTC calendar day so matching is consistent across timezones
  const dateStr =
    typeof date === "string" && /^\d{4}-\d{2}-\d{2}/.test(date)
      ? date.slice(0, 10)
      : sessionDate.toISOString().split("T")[0];
  const dayStart = new Date(dateStr + "T00:00:00.000Z");
  const dayEnd = new Date(dateStr + "T23:59:59.999Z");
  // Store date as UTC midnight for consistent queries
  const storedDate = dayStart;
  const expiresAt = getQRExpiry(type, dateStr);

  // CBS: (1) one QR per active location for CBS location leaders
  //       (2) one QR per ministry group so regular group leaders also get a code
  //           when physical attendance is marked or anyone generates CBS QR
  if (type === "cbs") {
    let locations = await CBSLocation.find({
      status: { $ne: "Inactive" },
    })
      .select("name branch")
      .lean();
    if (!locations.length) {
      const names = await Member.distinct("cbsLocation", {
        cbsLocation: { $nin: [null, ""] },
      });
      locations = names.filter(Boolean).map((name) => ({ name, branch }));
    }
    if (cbsLocation && !locations.some((l) => l.name === cbsLocation)) {
      locations.push({ name: cbsLocation, branch });
    }
    if (!locations.length && cbsLocation) {
      locations = [{ name: cbsLocation, branch }];
    }

    const created = [];
    // ── Location-scoped sessions (group: null) ──────────────────────────
    for (const loc of locations) {
      if (!loc.name) continue;
      let existing = await QRSession.findOne({
        type: "cbs",
        cbsLocation: loc.name,
        group: null,
        date: { $gte: dayStart, $lte: dayEnd },
      });
      if (!existing) {
        // legacy: location session without group:null explicitly
        existing = await QRSession.findOne({
          type: "cbs",
          cbsLocation: loc.name,
          date: { $gte: dayStart, $lte: dayEnd },
          $or: [{ group: null }, { group: { $exists: false } }, { group: "" }],
        });
      }
      if (existing) {
        created.push(existing);
        continue;
      }
      try {
        const session = new QRSession({
          token: crypto.randomBytes(24).toString("hex"),
          type: "cbs",
          group: null,
          cbsLocation: loc.name,
          branch: loc.branch || branch || "MOR Head Quarter",
          date: storedDate,
          expiresAt:
            new Date() > expiresAt
              ? new Date(Date.now() + 60 * 1000)
              : expiresAt,
          createdBy,
          createdByName,
          isActive: true,
        });
        await session.save();
        created.push(session);
      } catch (err) {
        console.error(
          `ensurePerGroupQRSessions CBS location ${loc.name}:`,
          err.message,
        );
      }
    }

    // ── Group-scoped sessions (so non-CBS group leaders see QR in their list)
    let groups = await Group.find({ isActive: { $ne: false } })
      .select("name branch")
      .lean();
    if (!groups.length) {
      const names = await Member.distinct("group", {
        group: { $nin: [null, ""] },
      });
      groups = names.filter(Boolean).map((name) => ({ name, branch }));
    } else {
      const known = new Set(groups.map((g) => g.name));
      const extra = await Member.distinct("group", {
        group: { $nin: [null, "", ...known] },
      });
      extra.filter(Boolean).forEach((name) => groups.push({ name, branch }));
    }

    for (const g of groups) {
      if (!g.name) continue;
      const existing = await QRSession.findOne({
        type: "cbs",
        group: g.name,
        date: { $gte: dayStart, $lte: dayEnd },
      });
      if (existing) {
        created.push(existing);
        continue;
      }
      try {
        const session = new QRSession({
          token: crypto.randomBytes(24).toString("hex"),
          type: "cbs",
          group: g.name,
          cbsLocation: cbsLocation || null,
          branch: g.branch || branch || "MOR Head Quarter",
          date: storedDate,
          expiresAt:
            new Date() > expiresAt
              ? new Date(Date.now() + 60 * 1000)
              : expiresAt,
          createdBy,
          createdByName,
          isActive: true,
        });
        await session.save();
        created.push(session);
      } catch (err) {
        console.error(
          `ensurePerGroupQRSessions CBS group ${g.name}:`,
          err.message,
        );
      }
    }

    // Prefer the caller's group session, then their location, then any
    if (preferredGroup) {
      const match = created.find((s) => s.group === preferredGroup);
      if (match) return match;
    }
    if (cbsLocation) {
      const match = created.find(
        (s) => s.cbsLocation === cbsLocation && !s.group,
      );
      if (match) return match;
    }
    return created.find((s) => s.group) || created[0] || null;
  }

  // Fellowship / evangelism: one QRSession per active group
  // Prefer Group collection; fall back to distinct member.group values so
  // we never miss a real ministry group that isn't in the Groups table yet.
  let groups = await Group.find({ isActive: { $ne: false } })
    .select("name branch")
    .lean();
  if (!groups.length) {
    const names = await Member.distinct("group", {
      group: { $nin: [null, ""] },
    });
    groups = names.filter(Boolean).map((name) => ({ name, branch }));
  } else {
    // Merge any member-only group names not yet in Group collection
    const known = new Set(groups.map((g) => g.name));
    const extra = await Member.distinct("group", {
      group: { $nin: [null, "", ...known] },
    });
    extra.filter(Boolean).forEach((name) => {
      groups.push({ name, branch });
    });
  }
  if (!groups.length) return null;

  const groupNames = groups.map((g) => g.name);

  // Find existing sessions for this type on this calendar day (any group)
  const existing = await QRSession.find({
    type,
    group: { $in: groupNames },
    date: { $gte: dayStart, $lte: dayEnd },
  }).lean();
  const have = new Set(
    existing.map((s) => s.group).filter((g) => g != null && g !== ""),
  );

  const created = [];
  for (const g of groups) {
    if (!g.name || have.has(g.name)) continue;
    // Still create sessions even if past cutoff so leaders can VIEW historical
    // codes; scanning is blocked separately by expiresAt on the scan route.
    const token = crypto.randomBytes(24).toString("hex");
    try {
      const session = new QRSession({
        token,
        type,
        group: g.name,
        cbsLocation: null,
        branch: g.branch || branch || "MOR Head Quarter",
        date: storedDate,
        expiresAt:
          new Date() > expiresAt ? new Date(Date.now() + 60 * 1000) : expiresAt,
        createdBy,
        createdByName,
        isActive: true,
      });
      await session.save();
      created.push(session);
      have.add(g.name);
    } catch (err) {
      // Duplicate token / race — ignore and continue for other groups
      console.error(
        `ensurePerGroupQRSessions create failed for ${g.name}:`,
        err.message,
      );
    }
  }

  // Prefer the caller's group session
  const allForDay = await QRSession.find({
    type,
    group: { $in: groupNames },
    date: { $gte: dayStart, $lte: dayEnd },
  }).sort({ createdAt: 1 });

  if (preferredGroup) {
    const match = allForDay.find((s) => s.group === preferredGroup);
    if (match) return match;
  }
  return allForDay[0] || created[0] || null;
}

/**
 * ensureAttendanceDateFromQR
 * When a QR session is created, seed Attendance docs for every group so the
 * date appears in manual attendance dropdowns immediately.
 */
async function ensureAttendanceDateFromQR(
  type,
  date,
  recordedBy,
  recordedByName,
) {
  const day = _sessionDayKey(date);
  if (type === "cbs") {
    await createMissingCBSLocationSessions({
      day,
      excludeLocation: null,
      recordedBy: recordedBy || null,
      recordedByName: recordedByName || "System (QR session)",
    });
    // Seed ministry-group CBS rows via a synthetic attendance
    await propagateSharedCBS({
      type: "cbs",
      date: new Date(day + "T00:00:00.000Z"),
      cbsLocation: null,
      recordedBy,
      recordedByName: recordedByName || "System (QR session)",
    });
    return;
  }
  if (!SHARED_SESSION_TYPES.includes(type)) return;
  // createMissingGroupSessions will merge Group + Member group names
  await createMissingGroupSessions({
    days: [{ type, day }],
    groups: [],
    recordedBy: recordedBy || null,
    recordedByName: recordedByName || "System (QR session)",
  });
}

/**
 * mirrorCBSToMinistryGroups
 * CBS is recorded at a location, but group leaders also need to see CBS
 * performance for their own members. For each present/absent record, upsert
 * a CBS attendance row into the member's ministry group Attendance document
 * for the same date (type=cbs, group=<member.group>).
 */
async function mirrorCBSToMinistryGroups({
  date,
  records,
  cbsLocation,
  recordedBy,
  recordedByName,
  branch,
  onlyPresent = true,
  undoIds = [],
}) {
  if (!Array.isArray(records) || !records.length) return;

  const dayStart = new Date(date);
  dayStart.setUTCHours(0, 0, 0, 0);
  const dayEnd = new Date(dayStart);
  dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);

  // A member's ministry-group CBS status for a day = present if he is present at
  // ANY CBS location register that day (his own location or a visited one).
  // Deriving it from the saved registers (instead of blindly copying this one
  // register) means: visitors count in their own group, un-marking a member here
  // removes the mirror, and a mark at another location is never downgraded.
  const dayLocRegs = await Attendance.find({
    type: "cbs",
    group: null,
    cbsLocation: { $nin: [null, ""] },
    date: { $gte: dayStart, $lt: dayEnd },
  })
    .select("records.memberId records.memberName records.status")
    .lean();
  const presentAnywhereIds = new Set();
  const presentAnywhereNames = new Set();
  for (const reg of dayLocRegs) {
    for (const rr of reg.records || []) {
      if (rr.status !== "present") continue;
      if (rr.memberId) presentAnywhereIds.add(rr.memberId.toString());
      if (rr.memberName) presentAnywhereNames.add(rr.memberName);
    }
  }
  const isPresentAnywhere = (memberId, name) =>
    (memberId && presentAnywhereIds.has(memberId.toString())) ||
    (name && presentAnywhereNames.has(name));

  // PERF: present marks always mirror. An absent row is only processed when the
  // member was PRESENT in this register before this save (undoIds) — i.e. the
  // leader un-marked him. Plain "absent" rows (the home members who simply did
  // not come) are never touched, so they cannot wipe a mark the member's own
  // group leader made. Absents never create new group docs.
  const undoSet = new Set((undoIds || []).map((x) => String(x)));
  const workRecords = records.filter(
    (r) =>
      r &&
      (r.status === "present" ||
        (!onlyPresent && r.memberId && undoSet.has(String(r.memberId)))),
  );
  if (!workRecords.length) return;

  // Resolve ministry group for every record (by memberId, then by name).
  const memberIds = [
    ...new Set(
      workRecords
        .map((r) => r.memberId)
        .filter(Boolean)
        .map((id) => id.toString()),
    ),
  ];
  const names = [
    ...new Set(
      workRecords.map((r) => r.memberName).filter((n) => n && String(n).trim()),
    ),
  ];

  const members = await Member.find({
    $or: [
      ...(memberIds.length ? [{ _id: { $in: memberIds } }] : []),
      ...(names.length ? [{ fullName: { $in: names } }] : []),
    ],
  })
    .select("_id group branch fullName")
    .lean();

  const memberById = {};
  const memberByName = {};
  members.forEach((m) => {
    memberById[m._id.toString()] = m;
    if (m.fullName) memberByName[m.fullName] = m;
  });

  const byGroup = {};
  for (const r of workRecords) {
    const mid = r.memberId ? r.memberId.toString() : null;
    const m =
      (mid && memberById[mid]) ||
      (r.memberName && memberByName[r.memberName]) ||
      null;
    if (!m || !m.group) continue;
    if (!byGroup[m.group]) byGroup[m.group] = [];
    byGroup[m.group].push({ record: r, member: m });
  }

  for (const [gName, items] of Object.entries(byGroup)) {
    // Prefer a true ministry-group row (group set, not a location register).
    let att = await Attendance.findOne({
      type: "cbs",
      group: gName,
      date: { $gte: dayStart, $lt: dayEnd },
    }).sort({ createdAt: 1 });
    // Nothing to undo and nothing to add → don't create a group doc for absents
    if (
      !att &&
      !items.some((it) =>
        isPresentAnywhere(it.member._id, it.record.memberName),
      )
    )
      continue;
    if (!att) {
      const groupMembers = await Member.find({ group: gName })
        .select("_id fullName")
        .lean();
      const initial = groupMembers.map((gm) => ({
        memberId: gm._id,
        memberName: gm.fullName,
        status: "absent",
        checkInTime: null,
        scanMethod: "manual",
      }));
      att = new Attendance({
        type: "cbs",
        group: gName,
        // Keep last known location for reference; group scope is what leaders query.
        cbsLocation: cbsLocation || null,
        branch: items[0]?.member?.branch || branch || null,
        date: dayStart,
        records: initial,
        stats: {
          total: initial.length,
          present: 0,
          absent: initial.length,
          percentage: 0,
        },
        recordedBy,
        recordedByName: recordedByName || "System (CBS mirror)",
      });
    }

    for (const { record: r, member: m } of items) {
      const mid = (r.memberId || m._id).toString();
      const er = att.records.find(
        (x) =>
          (x.memberId && x.memberId.toString() === mid) ||
          x.memberName === (r.memberName || m.fullName),
      );
      if (er) {
        if (r.status === "present") {
          er.status = "present";
          er.checkInTime = r.checkInTime
            ? new Date(r.checkInTime)
            : er.checkInTime || new Date();
          er.scanMethod = r.scanMethod || er.scanMethod || "manual";
        } else if (!isPresentAnywhere(m._id, r.memberName || m.fullName)) {
          // un-marked here and not present at any other location → undo mirror
          er.status = "absent";
          er.checkInTime = null;
        }
        if (!er.memberId) er.memberId = m._id;
        if (!er.memberName) er.memberName = m.fullName;
      } else {
        if (
          r.status !== "present" &&
          !isPresentAnywhere(m._id, r.memberName || m.fullName)
        )
          continue;
        att.records.push({
          memberId: m._id,
          memberName: r.memberName || m.fullName,
          status: r.status === "present" ? "present" : "absent",
          checkInTime:
            r.status === "present"
              ? r.checkInTime
                ? new Date(r.checkInTime)
                : new Date()
              : null,
          scanMethod: r.scanMethod || "manual",
        });
      }
    }

    const total = att.records.length;
    const present = att.records.filter((x) => x.status === "present").length;
    att.stats = {
      total,
      present,
      absent: total - present,
      percentage: total > 0 ? Math.round((present / total) * 100) : 0,
    };
    // Mark modified so nested record changes always persist
    att.markModified("records");
    att.markModified("stats");
    await att.save();
  }
}

/**
 * syncAttendanceToQRScans
 * When leaders mark physical (manual) attendance, push present members into
 * the matching QRSession.scans so View QR shows them alongside QR scans.
 */

/**
 * recomputeCBSLocationStats
 * Present = everyone marked present at THIS location (home members + visitors).
 * Absent  = home members of THIS location who are NOT present at ANY CBS location
 *           on the same calendar day (so a visitor is not "absent" at home).
 */
async function recomputeCBSLocationStats(cbsLocation, date) {
  if (!cbsLocation || !date) return null;
  const day =
    typeof date === "string" && /^\d{4}-\d{2}-\d{2}/.test(date)
      ? date.slice(0, 10)
      : new Date(date).toISOString().slice(0, 10);
  const dayStart = new Date(day + "T00:00:00.000Z");
  const dayEnd = new Date(dayStart);
  dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);

  // All CBS location registers for this day
  const dayLocSessions = await Attendance.find({
    type: "cbs",
    group: null,
    date: { $gte: dayStart, $lt: dayEnd },
    cbsLocation: { $nin: [null, ""] },
  }).lean();

  // Member IDs present at ANY location today
  const presentAnywhere = new Set();
  for (const sess of dayLocSessions) {
    for (const r of sess.records || []) {
      if (r.status === "present" && r.memberId) {
        presentAnywhere.add(r.memberId.toString());
      }
    }
  }

  // Home members of this location
  const homeMembers = await Member.find({ cbsLocation })
    .select("_id fullName group phoneNumber")
    .lean();
  const homeIds = new Set(homeMembers.map((m) => m._id.toString()));

  // This location's attendance doc
  let att = await Attendance.findOne({
    type: "cbs",
    group: null,
    cbsLocation,
    date: { $gte: dayStart, $lt: dayEnd },
  });
  if (!att) return null;

  // Present at this location
  const presentHere = (att.records || []).filter((r) => r.status === "present");
  const presentCount = presentHere.length;

  // Absent = home members not present anywhere
  const absentHome = homeMembers.filter(
    (m) => !presentAnywhere.has(m._id.toString()),
  );
  const absentCount = absentHome.length;

  // Ensure absent home members appear in records as absent (and present stay)
  // Visitors who are present stay; home members present elsewhere should not
  // remain listed as absent on this register.
  const byId = new Map();
  for (const r of att.records || []) {
    if (r.memberId) byId.set(r.memberId.toString(), r);
  }
  // Remove home members who are present elsewhere from this location's absent list
  const newRecords = [];
  for (const r of att.records || []) {
    const id = r.memberId ? r.memberId.toString() : null;
    if (r.status === "present") {
      newRecords.push(r);
      continue;
    }
    // absent row
    if (id && homeIds.has(id) && presentAnywhere.has(id)) {
      // attended elsewhere — do not list as absent here
      continue;
    }
    if (id && homeIds.has(id) && !presentAnywhere.has(id)) {
      newRecords.push(r);
      continue;
    }
    // non-home absent rows: drop (visitors shouldn't be absent here)
    if (id && !homeIds.has(id) && r.status !== "present") continue;
    if (!id && r.status !== "present") continue;
    newRecords.push(r);
  }
  // Ensure every truly-absent home member has a row
  const have = new Set(
    newRecords.filter((r) => r.memberId).map((r) => r.memberId.toString()),
  );
  for (const m of absentHome) {
    const id = m._id.toString();
    if (have.has(id)) continue;
    newRecords.push({
      memberId: m._id,
      memberName: m.fullName,
      status: "absent",
      checkInTime: null,
      scanMethod: "manual",
    });
  }

  att.records = newRecords;
  const total = presentCount + absentCount;
  att.stats = {
    total,
    present: presentCount,
    absent: absentCount,
    percentage: total > 0 ? Math.round((presentCount / total) * 100) : 0,
  };
  await att.save();
  return att;
}

/**
 * recordCBSPresentAtLocation
 * Marks a member present at the CBS location they attended. Does not write
 * presence into their home CBS location register. Ministry-group mirroring
 * is handled by mirrorCBSToMinistryGroups (called by POST/PUT attendance
 * and by the QR scan route). Recomputes location absent stats.
 */
async function recordCBSPresentAtLocation({
  member,
  cbsLocation,
  date,
  checkInTime,
  scanMethod,
  recordedBy,
  recordedByName,
  branch,
}) {
  if (!member || !cbsLocation) return null;
  const day =
    typeof date === "string" && /^\d{4}-\d{2}-\d{2}/.test(date)
      ? date.slice(0, 10)
      : new Date(date).toISOString().slice(0, 10);
  const dayStart = new Date(day + "T00:00:00.000Z");
  const dayEnd = new Date(dayStart);
  dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);

  let att = await Attendance.findOne({
    type: "cbs",
    group: null,
    cbsLocation,
    date: { $gte: dayStart, $lt: dayEnd },
  });
  if (!att) {
    const homeMembers = await Member.find({ cbsLocation })
      .select("_id fullName")
      .lean();
    const records = homeMembers.map((m) => ({
      memberId: m._id,
      memberName: m.fullName,
      status: "absent",
      checkInTime: null,
      scanMethod: "manual",
    }));
    att = new Attendance({
      type: "cbs",
      group: null,
      cbsLocation,
      branch: branch || null,
      date: dayStart,
      records,
      stats: {
        total: records.length,
        present: 0,
        absent: records.length,
        percentage: 0,
      },
      recordedBy,
      recordedByName: recordedByName || "System",
    });
  }

  const mid = member._id.toString();
  let row = att.records.find(
    (r) =>
      (r.memberId && r.memberId.toString() === mid) ||
      r.memberName === member.fullName,
  );
  if (row) {
    row.status = "present";
    row.checkInTime = checkInTime || new Date();
    row.scanMethod = scanMethod || "manual";
  } else {
    att.records.push({
      memberId: member._id,
      memberName: member.fullName,
      status: "present",
      checkInTime: checkInTime || new Date(),
      scanMethod: scanMethod || "manual",
    });
  }
  await att.save();

  // Recompute this location and the member's home location (if different)
  await recomputeCBSLocationStats(cbsLocation, dayStart);
  if (member.cbsLocation && member.cbsLocation !== cbsLocation) {
    await recomputeCBSLocationStats(member.cbsLocation, dayStart);
  }
  return att;
}

async function syncAttendanceToQRScans(attendance) {
  try {
    if (!attendance || !attendance.type || !attendance.date) return;
    if (!["fellowship", "cbs", "evangelism"].includes(attendance.type)) return;

    const dateStr = new Date(attendance.date).toISOString().split("T")[0];
    const dayStart = new Date(dateStr + "T00:00:00.000Z");
    const dayEnd = new Date(dateStr + "T23:59:59.999Z");

    const q = {
      type: attendance.type,
      date: { $gte: dayStart, $lte: dayEnd },
    };
    if (attendance.type === "cbs" && attendance.cbsLocation) {
      q.cbsLocation = attendance.cbsLocation;
    } else if (attendance.group) {
      q.group = attendance.group;
    }

    const sessions = await QRSession.find(q);
    if (!sessions.length) return;

    const presentRecords = (attendance.records || []).filter(
      (r) => r.status === "present",
    );
    if (!presentRecords.length) return;

    for (const session of sessions) {
      let changed = false;
      for (const r of presentRecords) {
        const mid = r.memberId ? r.memberId.toString() : null;
        const already = session.scans.find(
          (s) =>
            (mid && s.memberId && s.memberId.toString() === mid) ||
            s.memberName === r.memberName,
        );
        if (already) continue;

        // Resolve group/branch from member when possible
        let memberGroup = attendance.group || null;
        let memberBranch = attendance.branch || null;
        let membershipStatus = null;
        if (mid) {
          const m = await Member.findById(mid)
            .select("group branch membershipStatus")
            .lean();
          if (m) {
            memberGroup = m.group || memberGroup;
            memberBranch = m.branch || memberBranch;
            membershipStatus = m.membershipStatus || null;
          }
        }

        const checkIn = r.checkInTime ? new Date(r.checkInTime) : new Date();
        const timing =
          r.scanMethod === "qr"
            ? isOnTime(session.type, checkIn)
              ? "on_time"
              : "late"
            : "on_time"; // physical mark counts as on_time unless timed QR scan

        session.scans.push({
          memberId: r.memberId || null,
          memberName: r.memberName,
          group: memberGroup,
          branch: memberBranch || "MOR Head Quarter",
          membershipStatus,
          scanTime: checkIn,
          timing,
        });
        changed = true;
      }
      if (changed) await session.save();
    }
  } catch (err) {
    console.error("syncAttendanceToQRScans:", err.message);
  }
}

async function propagateSharedSessionToAllGroups(sourceAttendance) {
  try {
    const { type, date } = sourceAttendance;
    if (!type || !date) return;
    if (!SHARED_SESSION_TYPES.includes(type)) return;
    // A null-group ("All Groups") record already covers its members; per-group
    // copies would double-count sessions for leaders.
    if (!sourceAttendance.group) return;

    let groups = await Group.find({ isActive: { $ne: false } })
      .select("name branch")
      .lean();
    const known = new Set(groups.map((g) => g.name).filter(Boolean));
    const extra = await Member.distinct("group", {
      group: { $nin: [null, "", ...known] },
    });
    extra.filter(Boolean).forEach((name) => {
      groups.push({ name, branch: sourceAttendance.branch || null });
    });

    await createMissingGroupSessions({
      days: [{ type, day: _sessionDayKey(date) }],
      groups: groups.filter((g) => g.name && g.name !== sourceAttendance.group),
      recordedBy: sourceAttendance.recordedBy || null,
      recordedByName:
        sourceAttendance.recordedByName || "System (shared session)",
    });
  } catch (err) {
    console.error("propagateSharedSessionToAllGroups error:", err.message);
  }
}

/**
 * syncSharedSessions
 * PULL: make sure the given groups (default: all active groups) have a session
 * for every day on which ANY group has a fellowship / evangelism session.
 * Heals legacy data, QR-created sessions, brand-new groups, etc.
 */
async function syncSharedSessions(groupFilter = null) {
  try {
    const days = await Attendance.aggregate([
      {
        $match: {
          type: { $in: SHARED_SESSION_TYPES },
          group: { $ne: null },
        },
      },
      {
        $group: {
          _id: {
            type: "$type",
            day: {
              $dateToString: {
                format: "%Y-%m-%d",
                date: "$date",
                timezone: "UTC",
              },
            },
          },
        },
      },
    ]);
    if (!days.length) return 0;

    let groups = await Group.find({ isActive: { $ne: false } })
      .select("name branch")
      .lean();
    if (groupFilter) {
      const wanted = new Set([].concat(groupFilter));
      groups = groups.filter((g) => wanted.has(g.name));
    }
    return await createMissingGroupSessions({
      days: days.map((d) => ({ type: d._id.type, day: d._id.day })),
      groups: groups.filter((g) => g.name),
    });
  } catch (err) {
    console.error("syncSharedSessions error:", err.message);
    return 0;
  }
}

// Throttled per-group pull used by GET /api/attendance so a leader / member
// always sees every shared session the first time they open the app.
const _groupSyncAt = new Map();
// Throttled QR list healing — must not run full multi-day seed on every GET
const _qrHealAt = new Map();
function scheduleQRSessionsHeal(key, fn) {
  const last = _qrHealAt.get(key) || 0;
  if (Date.now() - last < 90 * 1000) return; // 90s per role/scope
  _qrHealAt.set(key, Date.now());
  setImmediate(() => {
    Promise.resolve()
      .then(fn)
      .catch((e) => console.error("QR sessions heal bg:", e.message));
  });
}

async function ensureGroupSharedSessions(
  groupName,
  { background = false } = {},
) {
  if (!groupName) return;
  const last = _groupSyncAt.get(groupName) || 0;
  // 60s throttle — writes already propagate; GET only needs occasional catch-up
  if (Date.now() - last < 60 * 1000) return;
  _groupSyncAt.set(groupName, Date.now());
  if (background) {
    setImmediate(() => {
      syncSharedSessions(groupName).catch((e) =>
        console.error("ensureGroupSharedSessions bg:", e.message),
      );
    });
    return;
  }
  await syncSharedSessions(groupName);
}

/**
 * Who should see / receive a notification (in-app + push)?
 *
 * Rules (one source of truth — the in-app list, the unread badge and the push
 * delivery all call this):
 *  - Head Shepherd / System Admin → EVERYTHING. They are the only roles that
 *    receive every notification.
 *  - Branch Head Shepherd → everything that belongs to THEIR branch (branch
 *    reports, group notices, reminders), global "general" notices and
 *    personal messages addressed to them (e.g. signups in their branch).
 *    Never another branch's traffic.
 *  - Group Leader → their own group's notices/reports, global "general"
 *    notices, fellowship/CBS/evangelism reminders and personal messages
 *    addressed to them (e.g. members of their group waiting for approval).
 *    Never another group's traffic.
 *  - Member (and CBS / Evangelism coordinators) → ONLY global "general"
 *    notices and fellowship/CBS/evangelism reminders that apply to them, plus
 *    personal messages addressed to them. Nothing else.
 */
const ALL_ACCESS_ROLES = ["Head Shepherd", "System Admin"];
const MEMBER_LEVEL_ROLES = [
  "Member",
  "CBS Coordinator",
  "Evangelism Coordinator",
];

// ── Activity coordinators ────────────────────────────────────────────────────
// CBS / Evangelism Coordinators are ordinary members for everything personal
// (their own attendance, profile, notifications, dashboard). On top of that they
// may open a read-only report of ONE activity across every branch and group.
// The activity is fixed by their role and enforced here on the server — the
// client can never widen it by changing a query-string.
const COORDINATOR_TYPE = {
  "CBS Coordinator": "cbs",
  "Evangelism Coordinator": "evangelism",
};
const isCoordinator = (user) =>
  !!user && Object.prototype.hasOwnProperty.call(COORDINATOR_TYPE, user.role);
// True when a coordinator is asking for the all-branches report view
// (the member dashboard sends coordinatorReport=1 from its report pages only).
const isCoordinatorReportRequest = (req) =>
  isCoordinator(req.user) &&
  ["1", "true"].includes(String(req.query.coordinatorReport || ""));

// True when the notification is aimed at this user's own group. A group name
// can exist in more than one branch, so the branch must match too when the
// notification carries one.
function notificationTargetsUserGroup(notification, user) {
  if (!notification.targetGroup || !user.group) return false;
  if (notification.targetGroup !== user.group) return false;
  if (notification.targetBranch && notification.targetBranch !== user.branch)
    return false;
  return true;
}

// general / reminder notices for members and group leaders:
// global → everyone, branch-scoped → that branch, group-scoped → that group.
function broadcastReachesGroupLevelUser(notification, user) {
  if (notification.targetGroup)
    return notificationTargetsUserGroup(notification, user);
  if (notification.targetBranch)
    return notification.targetBranch === user.branch;
  return true; // global
}

function notificationIsForUser(notification, user) {
  const userId = user._id.toString();
  if ((notification.deletedBy || []).some((id) => id?.toString() === userId))
    return false;

  // Personal always targets a single user — never broadcast
  if (notification.type === "personal") {
    if (!notification.targetUser) return false;
    return String(notification.targetUser) === userId;
  }

  // Head Shepherd & System Admin see everything
  if (ALL_ACCESS_ROLES.includes(user.role)) return true;

  // ── Members ──────────────────────────────────────────────────────────────
  // Only general announcements and activity reminders. Never reports, group
  // admin traffic or anything about other people (those are "personal"/"group"/
  // "report" and are rejected here).
  if (MEMBER_LEVEL_ROLES.includes(user.role)) {
    if (notification.type === "general" || notification.type === "reminder")
      return broadcastReachesGroupLevelUser(notification, user);
    return false;
  }

  // ── Group Leaders ────────────────────────────────────────────────────────
  if (user.role === "Group Leader") {
    if (notification.type === "general" || notification.type === "reminder")
      return broadcastReachesGroupLevelUser(notification, user);
    if (notification.type === "group" || notification.type === "report")
      return notificationTargetsUserGroup(notification, user);
    return false;
  }

  // ── Branch Head Shepherd ─────────────────────────────────────────────────
  if (user.role === "Branch Head Shepherd") {
    const sameBranch =
      !!notification.targetBranch && notification.targetBranch === user.branch;
    if (notification.type === "general" || notification.type === "reminder") {
      if (notification.targetBranch) return sameBranch;
      // Group-scoped with no branch tag: cannot prove it is in this branch.
      if (notification.targetGroup) return false;
      return true; // global
    }
    if (notification.type === "group" || notification.type === "report")
      return sameBranch;
    return false;
  }

  return false;
}

// Created on first use (needs the models and notificationIsForUser above).
let _pushService = null;
function getPushService() {
  if (!_pushService)
    _pushService = createPushService({
      PushSubscription,
      User,
      Notification,
      notificationIsForUser,
    });
  return _pushService;
}
async function sendPushForNotification(notification) {
  return getPushService().sendPushForNotification(notification);
}

async function sendSystemNotification(
  title,
  message,
  type = "general",
  targetGroup = null,
  targetUser = null,
  targetBranch = null,
) {
  try {
    // Force personal when a specific user is targeted so it can never
    // fall through as a broadcast "general" notification.
    let finalType = type || "general";
    if (targetUser) finalType = "personal";
    if (finalType === "personal" && !targetUser) {
      console.warn("Refusing personal notification without targetUser:", title);
      return;
    }
    const notification = await Notification.create({
      title,
      message,
      type: finalType,
      targetGroup: targetGroup || undefined,
      targetUser: targetUser || undefined,
      targetBranch: targetBranch || undefined,
      sentByName: "MOR System",
      sentByRole: "System",
    });
    await sendPushForNotification(notification);
  } catch (e) {
    console.error("sendSystemNotification error:", e.message);
  }
}

// QR timing helper
const QR_CUTOFFS = {
  fellowship: { h: 15, m: 30 },
  cbs: { h: 20, m: 0 },
  evangelism: { h: 21, m: 0 },
};
function getQRExpiry(type, dateStr) {
  const d = new Date(dateStr);
  const cut = QR_CUTOFFS[type] || { h: 23, m: 59 };
  d.setHours(cut.h, cut.m, 0, 0);
  return d;
}
function isOnTime(type, scanTime) {
  const t = new Date(scanTime);
  const h = t.getHours(),
    m = t.getMinutes();
  const mins = h * 60 + m;
  if (type === "fellowship") return mins <= 13 * 60 + 45;
  if (type === "cbs") return mins <= 18 * 60 + 20;
  return true;
}

// ========== SERVE PAGES ==========
app.get("/", (req, res) =>
  res.sendFile(path.join(__dirname, "../frontend/index.html")),
);
app.get("/group-leader", (req, res) =>
  res.sendFile(path.join(__dirname, "../frontend/group-leader.html")),
);
app.get("/member", (req, res) =>
  res.sendFile(path.join(__dirname, "../frontend/member.html")),
);
app.get("/qr-scan", (req, res) =>
  res.sendFile(path.join(__dirname, "../frontend/qr-scan.html")),
);
app.get("/branch", (req, res) =>
  res.sendFile(path.join(__dirname, "../frontend/branch.html")),
);
app.get("/branch.html", (req, res) =>
  res.sendFile(path.join(__dirname, "../frontend/branch.html")),
);
app.get("/api", (req, res) =>
  res.json({ name: "MOR System API", version: "2.0.0", status: "running" }),
);
app.get("/api/health", (req, res) =>
  res.json({
    status: "OK",
    timestamp: new Date(),
    database:
      mongoose.connection.readyState === 1 ? "Connected" : "Disconnected",
  }),
);

// ========== AUTH ROUTES ==========
app.post(
  "/api/auth/register-member",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const {
        fullName,
        phoneNumber: rawPhone,
        password,
        group,
        membershipStatus,
        branch,
        role,
        ...otherFields
      } = req.body;

      const phoneNumber = cleanPhoneInput(rawPhone);
      const trimmedName = (fullName || "").trim();

      if (!trimmedName || !phoneNumber || !password)
        return res
          .status(400)
          .json({ error: "fullName, phoneNumber and password are required" });
      if (String(password).length < 6)
        return res
          .status(400)
          .json({ error: "Password must be at least 6 characters" });

      // Strip fields that must not be copied from the client onto User/Member
      const {
        password: _pw,
        _id,
        id,
        __v,
        createdAt,
        updatedAt,
        lastLogin,
        approvedBy,
        approvedAt,
        addedBy,
        addedByName,
        approvalStatus,
        ...safeOther
      } = otherFields;

      // Normalize empty strings → skip so Mongoose does not CastError on Dates etc.
      const sanitized = {};
      for (const [k, v] of Object.entries(safeOther)) {
        if (v === "" || v === null || v === undefined) continue;
        sanitized[k] = v;
      }
      if (sanitized.dateOfBirth) {
        const d = normalizeBirthday(sanitized.dateOfBirth);
        if (!d) delete sanitized.dateOfBirth;
        else sanitized.dateOfBirth = d;
      }

      // Group Leaders may only add members to their own group
      let memberGroup = group || null;
      if (req.user.role === "Group Leader") {
        memberGroup = req.user.group || null;
      }

      const existingUser = await User.findOne({ phoneNumber });
      if (existingUser)
        return res
          .status(400)
          .json({ error: "Phone number already registered" });

      const existingMember = await Member.findOne({ phoneNumber });

      const hashedPassword = await bcrypt.hash(password, 10);
      const userBranch = branch || req.user.branch || "MOR Head Quarter";

      // Determine user role from member role field (default Member)
      const ALLOWED_ROLES = [
        "Member",
        "Group Leader",
        "CBS Coordinator",
        "Evangelism Coordinator",
        "Branch Head Shepherd",
        "Head Shepherd",
      ];
      let userRole = ALLOWED_ROLES.includes(role) ? role : "Member";

      // Only Head Shepherd / System Admin may assign elevated roles
      if (
        userRole !== "Member" &&
        !["Head Shepherd", "System Admin"].includes(req.user.role)
      ) {
        userRole = "Member";
      }

      const normalizedStatus = normalizeMembershipStatus(membershipStatus);
      const status = MEMBERSHIP_STATUSES.includes(normalizedStatus)
        ? normalizedStatus
        : "First Timer";

      const user = new User({
        fullName: trimmedName,
        phoneNumber,
        password: hashedPassword,
        role: userRole,
        branch: userBranch,
        group: memberGroup,
        membershipStatus: status,
        approvalStatus: "approved",
        approvedBy: req.user._id,
        approvedAt: new Date(),
        ...sanitized,
      });
      await user.save();

      let member = existingMember;
      if (!member) {
        member = new Member({
          fullName: trimmedName,
          phoneNumber,
          branch: userBranch,
          group: memberGroup,
          role: userRole === "Member" ? "Member" : role || "Member",
          membershipStatus: status,
          approvalStatus: "approved",
          approvedBy: req.user._id,
          approvedAt: new Date(),
          ...sanitized,
          addedBy: req.user._id,
          addedByName: req.user.fullName,
        });
        await member.save();
        if (member.group)
          await Group.findOneAndUpdate(
            { name: member.group },
            { $inc: { memberCount: 1 } },
          );
      } else {
        // Existing member record without a user account — approve and sync core fields
        member.fullName = member.fullName || trimmedName;
        member.branch = member.branch || userBranch;
        if (!member.group && memberGroup) member.group = memberGroup;
        member.approvalStatus = "approved";
        member.approvedBy = req.user._id;
        member.approvedAt = new Date();
        await member.save();
      }

      // Fire-and-forget: inject this member as absent into prior attendance sessions
      backfillAbsentForNewMember(member);

      await logActivity(
        `registered member ${trimmedName} with account`,
        req.user,
      );
      res
        .status(201)
        .json({ message: "Member registered successfully", member });
    } catch (error) {
      console.error("register-member error:", error);
      if (error && error.code === 11000) {
        return res
          .status(400)
          .json({ error: "Phone number already registered" });
      }
      if (error && error.name === "ValidationError") {
        const msg = Object.values(error.errors || {})
          .map((e) => e.message)
          .join("; ");
        return res.status(400).json({ error: msg || "Validation failed" });
      }
      if (error && error.name === "CastError") {
        return res
          .status(400)
          .json({ error: `Invalid value for field "${error.path}"` });
      }
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

app.post("/api/auth/register", async (req, res) => {
  try {
    const {
      fullName,
      phoneNumber,
      password,
      group,
      branch,
      membershipStatus,
      ...otherFields
    } = req.body;
    if (!fullName || !phoneNumber || !password || !group || !branch)
      return res.status(400).json({
        error:
          "Name, phone number, password, branch and ministry group are required",
      });
    // The public form calls this level "Intense"; retain the existing
    // internal value so attendance reports and historical records continue
    // to work without a data migration.
    const selectedStatus = normalizeMembershipStatus(membershipStatus);
    if (!MEMBERSHIP_STATUSES.includes(selectedStatus))
      return res
        .status(400)
        .json({ error: "Please select a valid membership status" });
    if (await User.findOne({ phoneNumber }))
      return res.status(400).json({ error: "Phone number already registered" });
    const hashedPassword = await bcrypt.hash(password, 10);
    const user = new User({
      fullName,
      phoneNumber,
      password: hashedPassword,
      role: "Member",
      branch: branch || "MOR Head Quarter",
      group: group || null,
      membershipStatus: selectedStatus,
      approvalStatus: "pending",
      ...otherFields,
    });
    await user.save();
    const member = new Member({
      fullName,
      phoneNumber,
      branch: branch || "MOR Head Quarter",
      group: group || null,
      membershipStatus: selectedStatus,
      approvalStatus: "pending",
      ...otherFields,
    });
    await member.save();
    // Fire-and-forget: inject this member as absent into all prior attendance
    // sessions for their group/branch so records are complete from day one.
    backfillAbsentForNewMember(member);

    // Create a persistent notification for the Group Leader and also inform the Head Shepherd.
    // The Group Leader's notification appears in their Notifications navigation as well as push.
    const groupApprovers =
      selectedStatus === "Leader"
        ? []
        : await User.find({
            role: "Group Leader",
            branch: branch || "MOR Head Quarter",
            group,
            approvalStatus: { $ne: "pending" },
          }).select("_id");
    const headShepherds = await User.find({
      role: "Head Shepherd",
      approvalStatus: { $ne: "pending" },
    }).select("_id");
    const branchShepherds = await User.find({
      role: "Branch Head Shepherd",
      branch: branch || "MOR Head Quarter",
      approvalStatus: { $ne: "pending" },
    }).select("_id");
    const displayStatus =
      selectedStatus === "Intense" ? "Intense" : selectedStatus;
    const groupTitle =
      selectedStatus === "Leader"
        ? "⏳ Leader Approval Required"
        : "⏳ Member Approval Required";
    const groupMessage = `${fullName} has signed up as ${displayStatus} in ${group} Group (${branch}) and is waiting for your approval.`;
    const headMessage =
      selectedStatus === "Leader"
        ? `${fullName} has signed up as ${displayStatus} in ${group} Group (${branch}) and is waiting for your approval.`
        : `${fullName} has signed up as ${displayStatus} in ${group} Group (${branch}) and is waiting for the group leader's approval.`;
    await Promise.all([
      ...groupApprovers.map((approver) =>
        sendSystemNotification(
          groupTitle,
          groupMessage,
          "personal",
          null,
          approver._id,
        ),
      ),
      ...headShepherds.map((approver) =>
        sendSystemNotification(
          "⏳ New Member Signup",
          headMessage,
          "personal",
          null,
          approver._id,
        ),
      ),
      ...branchShepherds.map((approver) =>
        sendSystemNotification(
          "⏳ New Member Signup",
          headMessage,
          "personal",
          null,
          approver._id,
        ),
      ),
    ]);
    res.status(201).json({
      message:
        "Your account is pending approval. Please wait for your shepherd to approve it before signing in.",
      pendingApproval: true,
    });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.post("/api/auth/login", async (req, res) => {
  try {
    const { phoneNumber, password } = req.body;
    const user = await User.findOne({ phoneNumber });
    if (!user) return res.status(401).json({ error: "Invalid credentials" });
    if (!(await bcrypt.compare(password, user.password)))
      return res.status(401).json({ error: "Invalid credentials" });
    if (user.approvalStatus && user.approvalStatus !== "approved")
      return res.status(403).json({
        error:
          user.approvalStatus === "rejected"
            ? "Your account registration was not approved. Please contact your shepherd."
            : "Your account is pending approval. Please wait for your shepherd before signing in.",
        pendingApproval: user.approvalStatus === "pending",
      });
    const isFirstLogin = !user.lastLogin;
    const token = jwt.sign(
      { userId: user._id, role: user.role },
      process.env.JWT_SECRET,
      { expiresIn: "7d" },
    );
    user.lastLogin = new Date();
    await user.save();
    await logActivity("logged in", user);
    res.json({
      message: "Login successful",
      token,
      user: {
        id: user._id,
        fullName: user.fullName,
        phoneNumber: user.phoneNumber,
        role: user.role,
        group: user.group,
        branch: user.branch,
        isSteward: user.isSteward,
        membershipStatus: user.membershipStatus,
        isBranchShepherd: user.isBranchShepherd,
        isCBSLeader: user.isCBSLeader,
        assignedCBSLocation: user.assignedCBSLocation,
        isGroupLeader: user.isGroupLeader,
        isFirstLogin,
      },
    });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== PENDING MEMBERSHIP APPROVALS ==========
// Leader-status members are approved by a branch shepherd (their own branch)
// or the Head Shepherd. All other membership statuses are approved by the
// leader of the selected ministry group.
function mayApproveMember(approver, applicant) {
  if (approver.role === "Head Shepherd" || approver.role === "System Admin")
    return applicant.membershipStatus === "Leader";
  if (approver.role === "Branch Head Shepherd")
    return (
      applicant.membershipStatus === "Leader" &&
      approver.branch === applicant.branch
    );
  if (approver.role === "Group Leader")
    return (
      applicant.membershipStatus !== "Leader" &&
      approver.branch === applicant.branch &&
      approver.group === applicant.group
    );
  return false;
}

app.get(
  "/api/approvals/pending",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  perf.cached(["User"]),
  async (req, res) => {
    try {
      const candidates = await User.find({ approvalStatus: "pending" })
        .select(
          "fullName phoneNumber branch group cbsLocation membershipStatus createdAt profilePhoto",
        )
        .lean();
      const members = candidates.filter((candidate) =>
        mayApproveMember(req.user, candidate),
      );
      res.json({ count: members.length, members });
    } catch (error) {
      res
        .status(500)
        .json({ error: error.message || "Could not load pending approvals" });
    }
  },
);

app.post(
  "/api/approvals/:userId/approve",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const applicant = await User.findById(req.params.userId);
      if (!applicant || applicant.approvalStatus !== "pending")
        return res.status(404).json({ error: "Pending applicant not found" });
      if (!mayApproveMember(req.user, applicant))
        return res
          .status(403)
          .json({ error: "You are not allowed to approve this member" });

      const approvedAt = new Date();
      applicant.approvalStatus = "approved";
      applicant.approvedBy = req.user._id;
      applicant.approvedAt = approvedAt;
      await applicant.save();
      await Member.updateOne(
        { phoneNumber: applicant.phoneNumber },
        {
          $set: {
            approvalStatus: "approved",
            approvedBy: req.user._id,
            approvedAt,
          },
        },
      );
      await sendSystemNotification(
        "✅ Account Approved",
        `Your MOR account has been approved by ${req.user.fullName}. You can now sign in and access the system.`,
        "personal",
        null,
        applicant._id,
      );

      // Notify Head Shepherds (all) and the Branch Head Shepherd of the
      // applicant's own branch that the member's account has been approved.
      const headShepherds = await User.find({
        $or: [
          { role: "Head Shepherd" },
          {
            role: "Branch Head Shepherd",
            branch: applicant.branch || "MOR Head Quarter",
          },
        ],
        approvalStatus: { $ne: "pending" },
      }).select("_id");
      const pronoun = String(applicant.gender || "")
        .toLowerCase()
        .startsWith("m")
        ? "He"
        : String(applicant.gender || "")
              .toLowerCase()
              .startsWith("f")
          ? "She"
          : "They";
      await Promise.all(
        headShepherds.map((shepherd) =>
          sendSystemNotification(
            "✅ Member Account Approved",
            `${applicant.fullName} MOR account has been approved by ${req.user.fullName}. ${pronoun} can now sign in and access the system.`,
            "personal",
            null,
            shepherd._id,
          ),
        ),
      );
      await logActivity(
        `approved ${applicant.fullName}'s membership`,
        req.user,
      );
      res.json({ message: `${applicant.fullName} has been approved` });
    } catch (error) {
      res
        .status(500)
        .json({ error: error.message || "Could not approve member" });
    }
  },
);

app.post(
  "/api/approvals/:userId/reject",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const applicant = await User.findById(req.params.userId);
      if (!applicant || applicant.approvalStatus !== "pending")
        return res.status(404).json({ error: "Pending applicant not found" });
      if (!mayApproveMember(req.user, applicant))
        return res
          .status(403)
          .json({ error: "You are not allowed to reject this member" });

      applicant.approvalStatus = "rejected";
      applicant.approvedBy = req.user._id;
      applicant.approvedAt = new Date();
      await applicant.save();
      await Member.updateOne(
        { phoneNumber: applicant.phoneNumber },
        {
          $set: {
            approvalStatus: "rejected",
            approvedBy: req.user._id,
            approvedAt: applicant.approvedAt,
          },
        },
      );
      await sendSystemNotification(
        "Account Registration Not Approved",
        `Your MOR account registration was not approved. Please contact your group leader or branch shepherd for more information.`,
        "personal",
        null,
        applicant._id,
      );
      await logActivity(
        `rejected ${applicant.fullName}'s membership`,
        req.user,
      );
      res.json({ message: `${applicant.fullName} has been rejected` });
    } catch (error) {
      res
        .status(500)
        .json({ error: error.message || "Could not reject member" });
    }
  },
);

app.get("/api/auth/verify", authMiddleware, async (req, res) => {
  res.json({
    valid: true,
    user: {
      id: req.user._id,
      role: req.user.role,
      fullName: req.user.fullName,
      branch: req.user.branch,
    },
  });
});

// ========== PROFILE ROUTES ==========
async function uploadProfilePhotoToCloudinary(file) {
  if (!file) throw new Error("No image was uploaded");
  if (!isAllowedProfileImage(file)) {
    const err = new Error(
      "Please upload a valid image (JPEG, PNG, GIF, WebP, HEIC/HEIF, AVIF, BMP or TIFF).",
    );
    err.statusCode = 400;
    throw err;
  }
  return new Promise((resolve, reject) => {
    const stream = cloudinary.uploader.upload_stream(
      {
        folder: "mor-system/profile-photos",
        resource_type: "image",
        transformation: [
          { width: 500, height: 500, crop: "fill", gravity: "face" },
        ],
      },
      (error, result) => {
        if (error) return reject(error);
        resolve(result.secure_url);
      },
    );
    stream.end(file.buffer);
  });
}

// Upload a photo without changing the currently authenticated user's profile.
// Used when leaders are creating a new member and need the resulting URL first.
app.post(
  "/api/profile/photo/upload",
  authMiddleware,
  upload.single("photo"),
  async (req, res) => {
    try {
      const photoUrl = await uploadProfilePhotoToCloudinary(req.file);
      res.json({ photoUrl, message: "Image uploaded successfully" });
    } catch (error) {
      console.error("Profile image upload error:", error);
      res
        .status(error.statusCode || 500)
        .json({ error: error.message || "Image upload failed" });
    }
  },
);

app.post(
  "/api/profile/photo",
  authMiddleware,
  upload.single("photo"),
  async (req, res) => {
    try {
      const photoUrl = await uploadProfilePhotoToCloudinary(req.file);
      await User.findByIdAndUpdate(req.user._id, { profilePhoto: photoUrl });
      await Member.findOneAndUpdate(
        { phoneNumber: req.user.phoneNumber },
        { profilePhoto: photoUrl },
      );
      res.json({ photoUrl, message: "Profile photo updated successfully" });
    } catch (error) {
      console.error("Profile photo update error:", error);
      res
        .status(error.statusCode || 500)
        .json({ error: error.message || "Profile photo update failed" });
    }
  },
);

app.get(
  "/api/profile",
  authMiddleware,
  perf.cached(["User", "Member"]),
  async (req, res) => {
    try {
      // req.user is already the full user (minus password): no second user read.
      const user = req.user;
      const member = await Member.findOne({
        phoneNumber: req.user.phoneNumber,
      }).lean();
      const profile = {
        ...(member || {}),
        fullName: user.fullName,
        phoneNumber: user.phoneNumber,
        role: user.role,
        branch: user.branch || member?.branch || "MOR Head Quarter",
        profilePhoto: member?.profilePhoto || user.profilePhoto || "",
        dateOfBirth: member?.dateOfBirth || user.dateOfBirth,
        gender: member?.gender || user.gender,
        address: member?.address || user.address,
        occupation: member?.occupation || user.occupation,
        school: member?.school || user.school,
        church: member?.church || user.church,
        cbsLocation: member?.cbsLocation || user.cbsLocation,
        group: member?.group || user.group,
        membershipStatus: member?.membershipStatus || user.membershipStatus,
        isSteward: member?.isSteward || user.isSteward || false,
        stewardSince: member?.stewardSince || user.stewardSince,
        isCBSLeader: user.isCBSLeader || false,
        assignedCBSLocation: user.assignedCBSLocation || null,
        isBranchShepherd: user.isBranchShepherd || false,
        assignedTo: member?.assignedTo || null,
        assignedToName: member?.assignedToName || null,
        userId: user._id,
      };
      res.json(profile);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.put("/api/profile", authMiddleware, async (req, res) => {
  try {
    const {
      fullName,
      address,
      occupation,
      school,
      church,
      profilePhoto,
      dateOfBirth,
      gender,
      cbsLocation,
      password,
    } = req.body || {};
    const user = await User.findById(req.user._id)
      .select("phoneNumber fullName")
      .lean();
    if (!user) return res.status(404).json({ error: "User not found" });
    const oldPhone = user.phoneNumber;
    const newPhone =
      typeof req.body.phoneNumber === "string"
        ? cleanPhoneInput(req.body.phoneNumber)
        : "";
    const phoneChanging = !!newPhone && newPhone !== oldPhone;
    if (phoneChanging) {
      // The member record that belongs to this login (matched by the OLD phone)
      const ownMember = await Member.findOne({ phoneNumber: oldPhone }).select(
        "_id",
      );
      const taken =
        (await User.exists({
          phoneNumber: newPhone,
          _id: { $ne: user._id },
        })) ||
        (await Member.exists({
          phoneNumber: newPhone,
          ...(ownMember ? { _id: { $ne: ownMember._id } } : {}),
        }));
      if (taken)
        return res
          .status(400)
          .json({
            error: "That phone number is already registered to another account",
          });
    }

    // Shared fields (User + Member). Birthday keeps day/month only.
    const shared = {};
    if (fullName && String(fullName).trim())
      shared.fullName = String(fullName).trim();
    if (address !== undefined) shared.address = address;
    if (occupation !== undefined) shared.occupation = occupation;
    if (school !== undefined) shared.school = school;
    if (church !== undefined) shared.church = church;
    if (profilePhoto) shared.profilePhoto = profilePhoto;
    if (gender) shared.gender = gender;
    if (cbsLocation !== undefined) shared.cbsLocation = cbsLocation;
    if (dateOfBirth) {
      const birthday = normalizeBirthday(dateOfBirth);
      if (!birthday)
        return res
          .status(400)
          .json({ error: "Please choose a valid birthday (day and month)" });
      shared.dateOfBirth = birthday;
    }

    const userSet = { ...shared };
    if (phoneChanging) userSet.phoneNumber = newPhone;
    if (password) {
      if (String(password).length < 6)
        return res
          .status(400)
          .json({ error: "Password must be at least 6 characters" });
      userSet.password = await bcrypt.hash(String(password), 10);
    }

    // $set updates (not user.save()): older leader accounts (Head Shepherd, Branch
    // Shepherd, Group Leader) can carry legacy values that fail whole-document
    // validation, which made saving the profile fail for them.
    if (Object.keys(userSet).length)
      await User.updateOne({ _id: user._id }, { $set: userSet });

    const memberSet = { ...shared, updatedAt: new Date() };
    if (phoneChanging) {
      memberSet.phoneNumber = newPhone;
      memberSet.phoneMissing = false;
    }
    await Member.updateOne({ phoneNumber: oldPhone }, { $set: memberSet });

    const updated = await User.findById(user._id).select("-password").lean();
    logActivity(
      phoneChanging
        ? `updated their profile and changed phone number to ${newPhone}`
        : "updated their profile",
      updated || req.user,
    );
    res.json(updated);
  } catch (error) {
    console.error("PUT /api/profile failed:", error);
    if (error && error.code === 11000)
      return res
        .status(400)
        .json({
          error: "That phone number is already registered to another account",
        });
    res
      .status(500)
      .json({
        error: "Could not save profile: " + (error.message || "server error"),
      });
  }
});

app.put("/api/profile/password", authMiddleware, async (req, res) => {
  try {
    const { currentPassword, newPassword } = req.body;
    const user = await User.findById(req.user._id);
    if (!(await bcrypt.compare(currentPassword, user.password)))
      return res.status(401).json({ error: "Current password is incorrect" });
    user.password = await bcrypt.hash(newPassword, 10);
    await user.save();
    res.json({ message: "Password updated successfully" });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== MEMBERS ROUTES ==========
app.get(
  "/api/members",
  authMiddleware,
  perf.cached(["Member", "User"]),
  async (req, res) => {
    try {
      const {
        group,
        status,
        search,
        steward,
        cbsLocation,
        branch,
        assignedTo,
      } = req.query;
      let query = { isInactive: { $ne: true } };
      // cbsOnly=true allows bypassing the group filter ONLY for CBS Location Leaders,
      // so they can see all members across groups at their assigned CBS location.
      // Regular Group Leaders always stay scoped to their own group.
      const cbsOnly =
        req.query.cbsOnly === "true" && req.user.isCBSLeader === true;
      // CBS location leaders may list members by cbsLocation without group lock
      const cbsLocQuery =
        req.user.isCBSLeader === true &&
        cbsLocation &&
        cbsLocation !== "All Locations";
      if (
        !cbsOnly &&
        !cbsLocQuery &&
        req.user.role === "Group Leader" &&
        req.user.group
      )
        query.group = req.user.group;
      if (req.user.role === "Branch Head Shepherd" && req.user.branch)
        query.branch = req.user.branch;
      if (group && group !== "All Groups") query.group = group;
      if (branch && branch !== "All Branches") query.branch = branch;
      if (status && status !== "All Statuses") {
        const normalized = normalizeMembershipStatus(status);
        // Match both new "Intense" and any not-yet-migrated "Intense Leader" rows
        if (normalized === "Intense")
          query.membershipStatus = { $in: ["Intense", "Intense Leader"] };
        else query.membershipStatus = normalized;
      }
      if (steward === "true") query.isSteward = true;
      if (cbsLocation && cbsLocation !== "All Locations")
        query.cbsLocation = cbsLocation;
      if (assignedTo) query.assignedTo = assignedTo;
      if (search)
        query.$or = [
          { fullName: { $regex: search, $options: "i" } },
          { phoneNumber: { $regex: search, $options: "i" } },
        ];
      // PERF: for large ministry lists (CBS leaders), skip heavy fields
      // fields=stats: dashboards only need name / group / status for counting, so skip
      // photos entirely (profile photos can be huge) and skip the User photo lookup.
      const statsOnly =
        req.query.fields === "stats" || req.query.fields === "report";
      const light =
        req.query.cbsOnly === "true" || req.query.fields === "light";
      let membersQ = Member.find(query).sort({ createdAt: -1 });
      if (statsOnly) {
        // fields=report is the printed group report: same light projection plus the
        // school and join date it needs. Still no photos.
        membersQ = membersQ.select(
          req.query.fields === "report"
            ? "_id fullName group branch cbsLocation membershipStatus school createdAt"
            : "_id fullName group branch cbsLocation membershipStatus isSteward",
        );
      } else if (light) {
        membersQ = membersQ.select(
          "_id fullName phoneNumber group branch cbsLocation membershipStatus isSteward profilePhoto",
        );
      }
      const members = await membersQ.lean();
      const phoneNumbers = members.map((m) => m.phoneNumber);
      // Only look up photos when there are members — avoid empty $in scans
      let userPhotoMap = {};
      if (phoneNumbers.length && !statsOnly) {
        const users = await User.find(
          {
            phoneNumber: { $in: phoneNumbers },
            profilePhoto: { $exists: true, $ne: "" },
          },
          { phoneNumber: 1, profilePhoto: 1 },
        ).lean();
        users.forEach((u) => {
          if (u.profilePhoto) userPhotoMap[u.phoneNumber] = u.profilePhoto;
        });
      }
      const enriched = members.map((m) => {
        if (!m.profilePhoto && userPhotoMap[m.phoneNumber])
          m.profilePhoto = userPhotoMap[m.phoneNumber];
        return m;
      });
      // Never let a browser/proxy reuse an old member list: steward and status
      // changes must show up on the very next request.
      res.set("Cache-Control", "no-store");
      res.json(enriched);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.post("/api/members", authMiddleware, async (req, res) => {
  try {
    if (req.user.role === "Group Leader" && req.body.group !== req.user.group)
      return res
        .status(403)
        .json({ error: "You can only add members to your own group" });

    // Never store password / auth fields on the Member document
    const { password, confirmPassword, _id, id, __v, ...body } = req.body || {};

    if (typeof body.phoneNumber === "string")
      body.phoneNumber = cleanPhoneInput(body.phoneNumber);

    // Drop empty strings that would cause CastError (e.g. dateOfBirth: "")
    for (const k of Object.keys(body)) {
      if (body[k] === "" || body[k] === null) delete body[k];
    }
    if (body.dateOfBirth) {
      const d = normalizeBirthday(body.dateOfBirth);
      if (!d) delete body.dateOfBirth;
      else body.dateOfBirth = d;
    }

    if (!body.fullName || !body.phoneNumber)
      return res
        .status(400)
        .json({ error: "fullName and phoneNumber are required" });

    const member = new Member({
      ...body,
      branch: body.branch || req.user.branch || "MOR Head Quarter",
      addedBy: req.user._id,
      addedByName: req.user.fullName,
    });
    await member.save();
    if (member.group)
      await Group.findOneAndUpdate(
        { name: member.group },
        { $inc: { memberCount: 1 } },
      );
    res.status(201).json(member);
  } catch (error) {
    console.error("POST /api/members error:", error);
    if (error && error.code === 11000)
      return res.status(400).json({ error: "Phone number already registered" });
    if (error && error.name === "ValidationError") {
      const msg = Object.values(error.errors || {})
        .map((e) => e.message)
        .join("; ");
      return res.status(400).json({ error: msg || "Validation failed" });
    }
    res.status(500).json({ error: error.message || "Server error" });
  }
});

// GET /api/members/:id — ONE member (used by the Edit Member form).
// The form used to download the whole member list (with every profile photo)
// just to find one person, which could take minutes on slow connections.
// The 24-hex pattern keeps this from shadowing /api/members/inactive, /import-history, etc.
app.get(
  "/api/members/:id([0-9a-fA-F]{24})",
  authMiddleware,
  async (req, res) => {
    try {
      const member = await Member.findById(req.params.id).lean();
      if (!member) return res.status(404).json({ error: "Member not found" });
      if (
        req.user.role === "Group Leader" &&
        req.user.isCBSLeader !== true &&
        member.group !== req.user.group
      )
        return res
          .status(403)
          .json({ error: "You can only view members in your own group" });
      if (
        req.user.role === "Branch Head Shepherd" &&
        req.user.branch &&
        (member.branch || "MOR Head Quarter") !== req.user.branch
      )
        return res
          .status(403)
          .json({ error: "You can only view members in your own branch" });
      if (!member.profilePhoto && member.phoneNumber) {
        const u = await User.findOne(
          { phoneNumber: member.phoneNumber },
          { profilePhoto: 1 },
        ).lean();
        if (u && u.profilePhoto) member.profilePhoto = u.profilePhoto;
      }
      res.set("Cache-Control", "no-store");
      res.json(member);
    } catch (error) {
      console.error("GET /api/members/:id error:", error);
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.put("/api/members/:id", authMiddleware, async (req, res) => {
  try {
    const member = await Member.findById(req.params.id);
    if (!member) return res.status(404).json({ error: "Member not found" });
    if (req.user.role === "Group Leader" && member.group !== req.user.group)
      return res
        .status(403)
        .json({ error: "You can only update members in your own group" });

    // Normalize UI alias "Intense" → "Intense"
    if (req.body.membershipStatus !== undefined)
      req.body.membershipStatus = normalizeMembershipStatus(
        req.body.membershipStatus,
      );

    // ── Phone change: must be unique, and also clears the "no phone" flag ──
    if (typeof req.body.phoneNumber === "string")
      req.body.phoneNumber = cleanPhoneInput(req.body.phoneNumber);
    else delete req.body.phoneNumber;
    // an empty phone box means "leave unchanged", never "erase the login ID"
    if (!req.body.phoneNumber) delete req.body.phoneNumber;
    const phoneChanging =
      !!req.body.phoneNumber && req.body.phoneNumber !== member.phoneNumber;
    if (phoneChanging) {
      const clash =
        (await Member.exists({
          phoneNumber: req.body.phoneNumber,
          _id: { $ne: member._id },
        })) || (await User.exists({ phoneNumber: req.body.phoneNumber }));
      if (clash)
        return res
          .status(400)
          .json({ error: "That phone number is already registered" });
      req.body.phoneMissing = false;
    }

    // ── FIX #3: Handle role field update — also sync User table role ──
    const updateData = { ...req.body, updatedAt: new Date() };
    if ("dateOfBirth" in updateData) {
      // day + month only; an empty / invalid value leaves the stored birthday alone
      const birthday = normalizeBirthday(updateData.dateOfBirth);
      if (birthday) updateData.dateOfBirth = birthday;
      else delete updateData.dateOfBirth;
    }

    // ── TRANSFER FIX: Capture old branch/group before updating ──
    const oldBranch = member.branch || "MOR Head Quarter";
    const oldGroup = member.group || null;
    const newBranch =
      req.body.branch !== undefined
        ? req.body.branch || "MOR Head Quarter"
        : oldBranch;
    const newGroup =
      req.body.group !== undefined ? req.body.group || null : oldGroup;
    const branchChanged = newBranch !== oldBranch;
    const groupChanged = newGroup !== oldGroup;

    const updatedMember = await Member.findByIdAndUpdate(
      req.params.id,
      updateData,
      { new: true, runValidators: false },
    );

    // ── TRANSFER: When branch or group changes ────────────────────────────
    //    Sessions are shared by every group, so we must NOT relabel session
    //    documents to the new group/branch. (Doing so moved the old group's
    //    whole session — all its members' records — into the new group, which
    //    made the old group lose sessions and the new group get duplicates.)
    //    The member keeps their history because it is matched by
    //    records.memberId; we only add them (absent) to the new group's
    //    existing sessions so the new leader's register is complete.
    // ──────────────────────────────────────────────────────────────────────
    if (branchChanged || groupChanged) {
      // Also update the memberName snapshot inside each record sub-document
      // in case the full name was changed at the same time as the transfer.
      if (req.body.fullName && req.body.fullName !== member.fullName) {
        await Attendance.updateMany(
          { "records.memberId": member._id },
          {
            $set: {
              "records.$[elem].memberName": req.body.fullName,
            },
          },
          {
            arrayFilters: [{ "elem.memberId": member._id }],
            multi: true,
          },
        );
      }

      // Put the member into every session the new group already has
      // (as absent). Safe to repeat — skips sessions that already list them.
      if (updatedMember) backfillAbsentForNewMember(updatedMember);

      // Decrement old group member count; increment new group member count
      if (groupChanged) {
        if (oldGroup)
          await Group.findOneAndUpdate(
            { name: oldGroup },
            { $inc: { memberCount: -1 } },
          );
        if (newGroup)
          await Group.findOneAndUpdate(
            { name: newGroup },
            { $inc: { memberCount: 1 } },
          );
      }

      await logActivity(
        `transferred member ${member.fullName} from ${oldBranch}/${oldGroup || "no group"} to ${newBranch}/${newGroup || "no group"} — attendance records migrated`,
        req.user,
      );
    }

    // Sync role to User table if role changed
    if (req.body.role) {
      const roleMap = {
        "Head Shepherd": "Head Shepherd",
        "Branch Head Shepherd": "Branch Head Shepherd",
        "Group Leader": "Group Leader",
        "CBS Coordinator": "CBS Coordinator",
        "Evangelism Coordinator": "Evangelism Coordinator",
        Member: "Member",
      };
      // Only HS/Admin may assign elevated roles via edit
      let newRole = roleMap[req.body.role] || "Member";
      if (
        newRole !== "Member" &&
        !["Head Shepherd", "System Admin"].includes(req.user.role)
      ) {
        newRole = member.role || "Member";
      }
      await User.findOneAndUpdate(
        { phoneNumber: member.phoneNumber },
        {
          role: newRole,
          isBranchShepherd: newRole === "Branch Head Shepherd",
          isGroupLeader: newRole === "Group Leader",
        },
        { runValidators: false },
      );
    }
    if (req.body.profilePhoto)
      await User.findOneAndUpdate(
        { phoneNumber: member.phoneNumber },
        { profilePhoto: req.body.profilePhoto },
        { runValidators: false },
      );
    // ── If membershipStatus changed, write a StatusChangeLog entry ──
    if (
      req.body.membershipStatus &&
      req.body.membershipStatus !== member.membershipStatus
    ) {
      const oldStatus = member.membershipStatus;
      const newStatus = req.body.membershipStatus;
      const statusOrder = [
        "First Timer",
        "Inconsistent",
        "Semi-Consistent",
        "Consistent",
        "Intense",
        "Leader",
      ];
      const oldIdx = statusOrder.indexOf(oldStatus);
      const newIdx = statusOrder.indexOf(newStatus);
      const direction =
        newIdx > oldIdx ? "up" : newIdx < oldIdx ? "down" : "manual";
      await writeStatusLog({
        memberId: member._id,
        memberName: member.fullName,
        memberPhone: member.phoneNumber,
        group: member.group,
        branch: member.branch || "MOR Head Quarter",
        fromStatus: oldStatus,
        toStatus: newStatus,
        direction,
        attendancePct: null,
        attended: null,
        totalSessions: null,
        quarter: currentQuarterLabel(),
        changeType: "manual",
        changedBy: req.user._id,
        changedByName: req.user.fullName,
      });
    }

    if (phoneChanging)
      await User.updateOne(
        { phoneNumber: member.phoneNumber },
        { $set: { phoneNumber: req.body.phoneNumber } },
      );
    await logActivity(`updated member ${member.fullName}`, req.user);
    res.json(updatedMember);
  } catch (error) {
    console.error("PUT /api/members/:id error:", error);
    res.status(500).json({ error: "Server error" });
  }
});

// ── BULK IMPORT (Excel / CSV) ────────────────────────────────────────────────
// Logic lives in ./importMembers.js (parser + planner + bulk writer).
//
//   POST /api/members/import-excel?dryRun=true  → preview only, nothing is saved
//   POST /api/members/import-excel              → import for real
//   GET  /api/members/import-template           → downloadable .xlsx template
//
// multipart/form-data fields:  excelFile (required), group (optional, ignored for
// Group Leaders), allowDuplicateNames ("true" to keep repeated names).
// Members WITHOUT a phone number are imported with a unique NOPHONE-… placeholder.
const memberImport = require("./importMembers");
const IMPORT_ROLES = [
  "Head Shepherd",
  "Branch Head Shepherd",
  "Group Leader",
  "System Admin",
];

async function importMembersHandler(req, res) {
  try {
    if (!req.file)
      return res.status(400).json({ error: "No Excel file uploaded" });

    const dryRun = String(req.query.dryRun || req.body.dryRun || "") === "true";
    const allowDuplicateNames =
      String(req.body.allowDuplicateNames || "") === "true";

    let parsed;
    try {
      parsed = memberImport.parseMemberWorkbook(req.file.buffer, {
        fileName: req.file.originalname,
      });
    } catch (e) {
      return res.status(400).json({ error: e.message });
    }

    const plan = await memberImport.planImport(parsed.rows, {
      Member,
      User,
      user: req.user,
      targetGroup: (req.body.group || "").trim() || null,
      allowDuplicateNames,
    });
    const summary = memberImport.summarisePlan(plan);

    const rowView = plan.map((p) => ({
      row: p.row,
      sheet: p.sheet,
      fullName: p.fullName,
      phone: p.phone,
      phoneMissing: p.phoneMissing,
      invalidPhone: p.invalidPhone,
      membershipStatus: p.membershipStatus,
      group: p.group,
      gender: p.gender,
      cbsLocation: p.cbsLocation,
      action: p.action,
      reason: p.reason,
    }));

    if (dryRun) {
      return res.json({
        dryRun: true,
        sheets: parsed.sheets,
        warnings: parsed.warnings,
        ...summary,
        rows: rowView,
      });
    }

    const result = await memberImport.commitPlan(plan, {
      Member,
      User,
      Group,
      bcrypt,
      user: req.user,
      defaultPassword: "member123",
    });

    const skippedDetails = [
      ...plan
        .filter((p) => p.action === "skip")
        .map((p) => ({
          row: p.row,
          name: p.fullName,
          phone: p.phone || "—",
          reason: p.reason,
        })),
      ...result.failed.map((f) => ({
        row: f.row,
        name: f.name,
        phone: f.phone || "—",
        reason: f.reason,
      })),
    ].sort((a, b) => a.row - b.row);

    const leaderGroup = req.user.group;
    const leaderBranch = req.user.branch || "MOR Head Quarter";
    try {
      // Members are already stored as Users + Members, so a fully successful
      // import leaves nothing worth keeping: no import log is written (the
      // Excel file itself is never stored — it is processed in memory).
      // A log is kept ONLY when rows were skipped, so the leader can still see
      // which rows failed and why. The Head Shepherd reset clears those too.
      if (skippedDetails.length > 0 || result.added === 0)
        await BulkImport.create({
          uploadedBy: req.user._id,
          uploadedByName: req.user.fullName,
          group: leaderGroup || (plan[0] && plan[0].group) || "N/A",
          branch: leaderBranch,
          fileName: req.file.originalname,
          totalRows: plan.length,
          successCount: result.added,
          skippedCount: skippedDetails.length,
          skippedDetails,
        });
      await logActivity(
        `bulk-imported ${result.added} members from Excel (${req.file.originalname})`,
        req.user,
      );
    } catch (logErr) {
      console.error("Import logging failed (import itself succeeded):", logErr);
    }

    // Make attendance history complete for the new members — in the background,
    // one member at a time, so the response is not delayed.
    const toBackfill = result.created.map((p) => ({
      fullName: p.fullName,
      group: p.group,
      branch: p.branch,
      phone: p.finalPhone,
    }));
    setImmediate(async () => {
      try {
        const members = await Member.find(
          { phoneNumber: { $in: toBackfill.map((m) => m.phone) } },
          { fullName: 1, group: 1, branch: 1 },
        ).lean();
        for (const m of members) await backfillAbsentForNewMember(m);
      } catch (e) {
        console.error("Import backfill error:", e.message);
      }
    });

    const withoutPhone = result.created.filter((p) => p.phoneMissing).length;
    res.json({
      message: `Import complete. ${result.added} member(s) added${result.updated ? `, ${result.updated} updated` : ""}, ${skippedDetails.length} skipped.`,
      successCount: result.added,
      savedCount: result.added, // alias for older clients
      updatedCount: result.updated,
      withoutPhone,
      skippedCount: skippedDetails.length,
      errorCount: result.failed.length,
      skippedDetails,
      skipped: skippedDetails, // alias for older clients
    });
  } catch (error) {
    console.error("Excel import error:", error);
    res
      .status(500)
      .json({ error: error.message || "Server error during import" });
  }
}

// canonical URL + legacy alias share the very same handler
for (const url of ["/api/members/import-excel", "/api/members/bulk-upload"]) {
  app.post(
    url,
    authMiddleware,
    roleMiddleware(...IMPORT_ROLES),
    excelUpload.single("excelFile"),
    importMembersHandler,
  );
}

app.get(
  "/api/members/import-template",
  authMiddleware,
  roleMiddleware(...IMPORT_ROLES),
  (req, res) => {
    res.set({
      "Content-Type":
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      "Content-Disposition":
        'attachment; filename="members-import-template.xlsx"',
    });
    res.send(memberImport.buildTemplateBuffer());
  },
);

// ── GET /api/members/import-history — list past bulk imports for this leader ──
app.get("/api/members/import-history", authMiddleware, async (req, res) => {
  try {
    const query =
      req.user.role === "Group Leader" ? { uploadedBy: req.user._id } : {};
    const history = await BulkImport.find(query)
      .sort({ createdAt: -1 })
      .limit(20);
    res.json(history);
  } catch (e) {
    res.status(500).json({ error: "Server error" });
  }
});

app.delete(
  "/api/members/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const member = await Member.findById(req.params.id);
      if (!member) return res.status(404).json({ error: "Member not found" });
      // Branch shepherds can only permanently delete members in their branch
      if (
        req.user.role === "Branch Head Shepherd" &&
        member.branch !== req.user.branch
      )
        return res
          .status(403)
          .json({ error: "You can only delete members in your own branch" });
      const memberName = member.fullName;
      const groupName = member.group || member.previousGroup;
      await Member.findByIdAndDelete(req.params.id);
      await User.findOneAndDelete({ phoneNumber: member.phoneNumber });
      await Attendance.updateMany(
        { "records.memberName": memberName },
        { $pull: { records: { memberName } } },
      );
      await Assignment.deleteMany({ member: req.params.id });
      await DeleteRequest.deleteMany({ member: req.params.id });
      if (groupName)
        await Group.findOneAndUpdate(
          { name: groupName },
          { $inc: { memberCount: -1 } },
        );
      await logActivity(`permanently deleted member ${memberName}`, req.user);
      res.json({ message: `Member ${memberName} deleted successfully` });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

// ── Delete Requests (Group Leader soft-remove flow) ──────────────────────────
app.post(
  "/api/delete-requests",
  authMiddleware,
  roleMiddleware("Group Leader"),
  async (req, res) => {
    try {
      const { memberId, reason } = req.body || {};
      if (!memberId || !reason || !String(reason).trim())
        return res
          .status(400)
          .json({ error: "memberId and reason are required" });
      const member = await Member.findById(memberId);
      if (!member) return res.status(404).json({ error: "Member not found" });
      if (member.group !== req.user.group)
        return res
          .status(403)
          .json({
            error:
              "You can only request deletion for members in your own group",
          });
      if (member.isInactive)
        return res
          .status(400)
          .json({ error: "This member is already inactive" });
      const existing = await DeleteRequest.findOne({
        member: member._id,
        status: "pending",
      });
      if (existing)
        return res
          .status(400)
          .json({
            error: "A delete request for this member is already pending",
          });

      const dr = await DeleteRequest.create({
        member: member._id,
        memberName: member.fullName,
        phoneNumber: member.phoneNumber || "",
        group: member.group,
        branch: member.branch || req.user.branch || "MOR Head Quarter",
        reason: String(reason).trim(),
        requestedBy: req.user._id,
        requestedByName: req.user.fullName,
        status: "pending",
      });

      // Notify Head Shepherd (all) and Branch Head Shepherd of the branch
      const shepherds = await User.find({
        $or: [
          { role: "Head Shepherd" },
          {
            role: "Branch Head Shepherd",
            branch: member.branch || "MOR Head Quarter",
          },
        ],
        approvalStatus: { $ne: "pending" },
      }).select("_id fullName");
      for (const s of shepherds) {
        await sendSystemNotification(
          "🗑️ Delete Request",
          `${req.user.fullName} requested to remove ${member.fullName} from group "${member.group}". Reason: ${String(reason).trim()}`,
          "personal",
          null,
          s._id,
        );
      }
      await logActivity(
        `requested deletion of member ${member.fullName} from ${member.group}`,
        req.user,
      );
      res
        .status(201)
        .json({ message: "Delete request submitted", request: dr });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

app.get(
  "/api/delete-requests",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const query = { status: "pending" };
      if (req.user.role === "Branch Head Shepherd" && req.user.branch)
        query.branch = req.user.branch;
      const requests = await DeleteRequest.find(query)
        .sort({ createdAt: -1 })
        .lean();
      res.json({ count: requests.length, requests });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

app.post(
  "/api/delete-requests/:id/approve",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const dr = await DeleteRequest.findById(req.params.id);
      if (!dr || dr.status !== "pending")
        return res
          .status(404)
          .json({ error: "Pending delete request not found" });
      if (
        req.user.role === "Branch Head Shepherd" &&
        dr.branch !== req.user.branch
      )
        return res
          .status(403)
          .json({ error: "You can only approve requests in your branch" });

      const member = await Member.findById(dr.member);
      if (!member) return res.status(404).json({ error: "Member not found" });

      const previousGroup = member.group || dr.group;
      member.isInactive = true;
      member.previousGroup = previousGroup;
      member.inactiveReason = dr.reason;
      member.inactiveAt = new Date();
      member.inactiveBy = req.user._id;
      member.group = null;
      member.updatedAt = new Date();
      await member.save();

      // Sync User: clear group so they are ordinary user (still can log in)
      await User.updateOne(
        { phoneNumber: member.phoneNumber },
        {
          $set: {
            group: null,
            isGroupLeader: false,
            role: "Member",
          },
        },
      );

      if (previousGroup)
        await Group.findOneAndUpdate(
          { name: previousGroup },
          { $inc: { memberCount: -1 } },
        );

      dr.status = "approved";
      dr.reviewedBy = req.user._id;
      dr.reviewedByName = req.user.fullName;
      dr.reviewedAt = new Date();
      await dr.save();

      // Notify the requesting group leader
      if (dr.requestedBy) {
        await sendSystemNotification(
          "✅ Delete Request Approved",
          `Your request to remove ${member.fullName} from "${previousGroup}" was approved by ${req.user.fullName}.`,
          "personal",
          null,
          dr.requestedBy,
        );
      }

      await logActivity(
        `approved deletion of ${member.fullName} from ${previousGroup}`,
        req.user,
      );
      res.json({
        message: `${member.fullName} removed from group and marked inactive`,
        member,
      });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

app.post(
  "/api/delete-requests/:id/cancel",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const dr = await DeleteRequest.findById(req.params.id);
      if (!dr || dr.status !== "pending")
        return res
          .status(404)
          .json({ error: "Pending delete request not found" });
      if (
        req.user.role === "Branch Head Shepherd" &&
        dr.branch !== req.user.branch
      )
        return res
          .status(403)
          .json({ error: "You can only cancel requests in your branch" });

      dr.status = "cancelled";
      dr.reviewedBy = req.user._id;
      dr.reviewedByName = req.user.fullName;
      dr.reviewedAt = new Date();
      await dr.save();

      if (dr.requestedBy) {
        await sendSystemNotification(
          "❌ Delete Request Cancelled",
          `Your request to remove ${dr.memberName} from "${dr.group}" was cancelled by ${req.user.fullName}. The member remains in the group.`,
          "personal",
          null,
          dr.requestedBy,
        );
      }
      await logActivity(
        `cancelled delete request for ${dr.memberName}`,
        req.user,
      );
      res.json({ message: "Delete request cancelled" });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

// ── Inactive members list / restore ──────────────────────────────────────────
app.get(
  "/api/members/inactive",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  perf.cached(["Member"]),
  async (req, res) => {
    try {
      const { branch, group } = req.query;
      const query = { isInactive: true };
      if (req.user.role === "Group Leader") {
        // Group leaders only see members removed from their group
        query.previousGroup = req.user.group;
      } else if (req.user.role === "Branch Head Shepherd") {
        query.branch = req.user.branch;
        if (group && group !== "All Groups") query.previousGroup = group;
      } else {
        // Head Shepherd / Admin
        if (branch && branch !== "All Branches") query.branch = branch;
        if (group && group !== "All Groups") query.previousGroup = group;
      }
      const members = await Member.find(query).sort({ inactiveAt: -1 }).lean();
      res.json({ count: members.length, members });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

app.post(
  "/api/members/:id/restore",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const member = await Member.findById(req.params.id);
      if (!member || !member.isInactive)
        return res.status(404).json({ error: "Inactive member not found" });

      const restoreGroup = member.previousGroup;
      if (!restoreGroup)
        return res
          .status(400)
          .json({ error: "No previous group recorded for this member" });

      if (req.user.role === "Group Leader") {
        if (restoreGroup !== req.user.group)
          return res
            .status(403)
            .json({ error: "You can only restore members to your own group" });
      } else if (req.user.role === "Branch Head Shepherd") {
        if (member.branch !== req.user.branch)
          return res
            .status(403)
            .json({ error: "You can only restore members in your branch" });
      }

      member.isInactive = false;
      member.group = restoreGroup;
      member.previousGroup = null;
      member.inactiveReason = null;
      member.inactiveAt = null;
      member.inactiveBy = null;
      member.updatedAt = new Date();
      await member.save();

      await User.updateOne(
        { phoneNumber: member.phoneNumber },
        { $set: { group: restoreGroup } },
      );

      await Group.findOneAndUpdate(
        { name: restoreGroup },
        { $inc: { memberCount: 1 } },
      );

      // Cancel any leftover pending delete request
      await DeleteRequest.updateMany(
        { member: member._id, status: "pending" },
        {
          $set: {
            status: "cancelled",
            reviewedBy: req.user._id,
            reviewedByName: req.user.fullName,
            reviewedAt: new Date(),
          },
        },
      );

      await logActivity(
        `restored member ${member.fullName} to group ${restoreGroup}`,
        req.user,
      );
      res.json({
        message: `${member.fullName} restored to ${restoreGroup}`,
        member,
      });
    } catch (error) {
      res.status(500).json({ error: error.message || "Server error" });
    }
  },
);

app.post(
  "/api/members/sync-photos",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      // Called by the dashboards on open. Cheap no-op if it ran in the last 10 min.
      if (Date.now() - (global.__lastPhotoSync || 0) < 10 * 60 * 1000)
        return res.json({ message: "Photo sync ran recently", synced: 0 });
      global.__lastPhotoSync = Date.now();

      const noPhoto = {
        $or: [
          { profilePhoto: { $exists: false } },
          { profilePhoto: "" },
          { profilePhoto: null },
        ],
      };
      // 1) only members that actually lack a photo
      const needing = await Member.find(noPhoto, { phoneNumber: 1 }).lean();
      const phones = needing.map((m) => m.phoneNumber).filter(Boolean);
      if (!phones.length)
        return res.json({ message: "Synced photos for 0 members", synced: 0 });
      // 2) only the users (with photos) matching those members
      const users = await User.find(
        {
          phoneNumber: { $in: phones },
          profilePhoto: { $exists: true, $ne: "" },
        },
        { phoneNumber: 1, profilePhoto: 1 },
      ).lean();
      if (!users.length)
        return res.json({ message: "Synced photos for 0 members", synced: 0 });
      // 3) one bulk write instead of one round-trip per user
      const result = await Member.bulkWrite(
        users.map((u) => ({
          updateOne: {
            filter: { phoneNumber: u.phoneNumber, ...noPhoto },
            update: { $set: { profilePhoto: u.profilePhoto } },
          },
        })),
        { ordered: false },
      );
      const synced = result.modifiedCount || 0;
      res.json({ message: `Synced photos for ${synced} members`, synced });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.post(
  "/api/members/:id/toggle-steward",
  authMiddleware,
  async (req, res) => {
    try {
      const member = await Member.findById(req.params.id);
      if (!member) return res.status(404).json({ error: "Member not found" });
      if (req.user.role === "Group Leader" && member.group !== req.user.group)
        return res
          .status(403)
          .json({ error: "You can only manage stewards in your own group" });
      // The client sends the state it wants ({ isSteward: true|false }) so a
      // double-tap or a retried request can never flip the member back.
      // With no body we keep the old behaviour and simply toggle.
      const wanted =
        typeof req.body?.isSteward === "boolean"
          ? req.body.isSteward
          : !member.isSteward;
      if (member.isSteward !== wanted) {
        member.isSteward = wanted;
        member.stewardSince = wanted ? new Date() : undefined;
        await member.save();
      }
      res.set("Cache-Control", "no-store");
      res.json(member);
      // Group steward count is bookkeeping: do it after replying so the
      // shepherd sees the change immediately.
      if (member.group) {
        Member.countDocuments({ group: member.group, isSteward: true })
          .then((stewardCount) =>
            Group.findOneAndUpdate({ name: member.group }, { stewardCount }),
          )
          .catch((err) => console.error("stewardCount update failed:", err));
      }
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== ATTENDANCE ROUTES ==========

// GET /api/attendance-years — returns distinct years that have attendance records
app.get(
  "/api/attendance-years",
  authMiddleware,
  perf.cached(["Attendance"]),
  async (req, res) => {
    try {
      // Use aggregation to extract years without loading full documents
      const result = await Attendance.aggregate([
        { $project: { year: { $year: "$date" } } },
        { $group: { _id: "$year" } },
        { $sort: { _id: -1 } },
      ]);
      const years = result.map((r) => r._id);
      res.json(years);
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  },
);

// GET /api/attendance-dates — distinct session dates (YYYY-MM-DD) for a type.
// Shared across ALL groups and branches so every group sees the same session dates
// in their date dropdown once any group has started marking attendance for that day.
app.get(
  "/api/attendance-dates",
  authMiddleware,
  perf.cached(["Attendance", "QRSession"]),
  async (req, res) => {
    try {
      const { type, year } = req.query;
      const match = {};
      if (type) match.type = type;
      const y = year ? parseInt(year, 10) : null;
      if (y && !isNaN(y) && y > 2000 && y < 2100) {
        match.date = {
          $gte: new Date(Date.UTC(y, 0, 1)),
          $lt: new Date(Date.UTC(y + 1, 0, 1)),
        };
      } else if (!year || String(year).toLowerCase() !== "all") {
        // Default to current year (same as /api/attendance)
        const cy = new Date().getFullYear();
        match.date = {
          $gte: new Date(Date.UTC(cy, 0, 1)),
          $lt: new Date(Date.UTC(cy + 1, 0, 1)),
        };
      }
      const result = await Attendance.aggregate([
        { $match: match },
        {
          $group: {
            _id: {
              $dateToString: {
                format: "%Y-%m-%d",
                date: "$date",
                timezone: "UTC",
              },
            },
          },
        },
        { $sort: { _id: -1 } },
      ]);
      // Also include dates from QR sessions so a manually generated QR date
      // appears in the manual attendance dropdown even before any scan.
      const qrMatch = {};
      if (type) qrMatch.type = type;
      if (match.date) qrMatch.date = match.date;
      const qrDates = await QRSession.aggregate([
        { $match: qrMatch },
        {
          $group: {
            _id: {
              $dateToString: {
                format: "%Y-%m-%d",
                date: "$date",
                timezone: "UTC",
              },
            },
          },
        },
      ]);
      const dateSet = new Set(result.map((r) => r._id));
      qrDates.forEach((r) => dateSet.add(r._id));
      const dates = Array.from(dateSet).sort().reverse();
      res.set("Cache-Control", "private, max-age=15");
      res.json(dates);
    } catch (e) {
      res.status(500).json({ error: e.message || "Server error" });
    }
  },
);

// POST /api/attendance/sync-shared-sessions
// One-time / maintenance: for every existing fellowship/evangelism session that
// was started by a specific group, ensure every other group has a matching
// session document (members marked absent). Safe to run multiple times.
app.post(
  "/api/attendance/sync-shared-sessions",
  authMiddleware,
  async (req, res) => {
    try {
      const role = req.user.role;
      if (
        role !== "Head Shepherd" &&
        role !== "System Admin" &&
        role !== "Branch Head Shepherd"
      ) {
        return res.status(403).json({ error: "Forbidden" });
      }

      const created = await syncSharedSessions();

      res.json({
        message: "Shared sessions synced across groups",
        sessionsCreated: created,
      });
    } catch (e) {
      console.error("sync-shared-sessions error:", e);
      res.status(500).json({ error: e.message || "Server error" });
    }
  },
);

// POST /api/attendance/reset — PERMANENTLY erase ONE category of attendance.
// Head Shepherd only. IRREVERSIBLE: there is no archive and no undo.
// Body: { category: "fellowship" | "cbs" | "evangelism", confirmation: "RESET <CATEGORY>", password }
const RESETTABLE_ATTENDANCE_TYPES = ["fellowship", "cbs", "evangelism"];
app.post("/api/attendance/reset", authMiddleware, async (req, res) => {
  try {
    if (req.user.role !== "Head Shepherd") {
      return res
        .status(403)
        .json({ error: "Only the Head Shepherd can reset attendance records" });
    }
    // Re-authenticate: the Head Shepherd must re-enter their own password.
    const password = String(req.body?.password || "");
    if (!password) {
      return res.status(400).json({ error: "Enter your password to confirm" });
    }
    const me = await User.findById(req.user._id).select("password");
    if (!me || !(await bcrypt.compare(password, me.password))) {
      return res.status(401).json({ error: "Incorrect password" });
    }
    const category = String(req.body?.category || "").toLowerCase();
    if (!RESETTABLE_ATTENDANCE_TYPES.includes(category)) {
      return res.status(400).json({
        error: "Choose exactly one category: fellowship, cbs or evangelism",
      });
    }
    const expected = `RESET ${category.toUpperCase()}`;
    if (
      String(req.body?.confirmation || "")
        .trim()
        .toUpperCase() !== expected
    ) {
      return res
        .status(400)
        .json({ error: `Confirmation text must be exactly "${expected}"` });
    }

    // Only the chosen category is touched. QR check-in sessions of the same
    // category are attendance data too, so they go with it.
    const att = await Attendance.deleteMany({ type: category });
    const qr = await QRSession.deleteMany({ type: category });
    // Whatever the category, a reset also clears these (they are not per-category):
    //   notifications, status change logs and Excel bulk-import logs.
    const notifs = await Notification.deleteMany({});
    const statusLogs = await StatusChangeLog.deleteMany({});
    const imports = await BulkImport.deleteMany({});
    // Everything derived from attendance goes too, so no count or history of the
    // erased sessions survives anywhere:
    //  • status updates (pending/auto status changes computed from attendance %)
    //  • auto-generated attendance reports (weekly inconsistency etc.)
    //  • activity-log lines about marking / QR-scanning THIS category
    const statusUpdates = await StatusUpdate.deleteMany({});
    const autoReports = await Report.deleteMany({
      type: { $in: ["inconsistency", "auto"] },
    });
    const activity = await ActivityLog.deleteMany({
      $or: [
        { action: `recorded ${category} attendance` },
        { action: { $regex: `^scanned QR attendance \\(${category}\\)` } },
      ],
    });

    logActivity(
      "reset attendance",
      req.user,
      `Permanently erased ALL ${category} attendance (${att.deletedCount} sessions, ${qr.deletedCount} QR sessions) plus ${notifs.deletedCount} notifications, ${statusLogs.deletedCount} status logs, ${statusUpdates.deletedCount} status updates, ${autoReports.deletedCount} auto reports, ${activity.deletedCount} activity lines, ${imports.deletedCount} import logs`,
    );
    res.json({
      message: `All ${category} attendance records have been erased`,
      category,
      attendanceDeleted: att.deletedCount,
      qrSessionsDeleted: qr.deletedCount,
      notificationsDeleted: notifs.deletedCount,
      statusLogsDeleted: statusLogs.deletedCount,
      importLogsDeleted: imports.deletedCount,
      statusUpdatesDeleted: statusUpdates.deletedCount,
      autoReportsDeleted: autoReports.deletedCount,
      activityLinesDeleted: activity.deletedCount,
    });
  } catch (e) {
    console.error("attendance reset error:", e);
    res.status(500).json({ error: e.message || "Server error" });
  }
});

// Head Shepherd / System Admin results depend only on Attendance; every other
// role is scoped through Member lookups too.
app.get(
  "/api/attendance",
  authMiddleware,
  perf.cached((req) =>
    req.user && ["Head Shepherd", "System Admin"].includes(req.user.role)
      ? ["Attendance"]
      : ["Attendance", "Member"],
  ),
  async (req, res) => {
    try {
      const { type, group, cbsLocation, date, branch } = req.query;
      let query = {};
      let memberForDedupe = null;
      const coordReport = isCoordinatorReportRequest(req);
      if (type) query.type = type;
      // Coordinators are locked to their own activity type — always.
      if (coordReport) query.type = COORDINATOR_TYPE[req.user.role];
      const groupFilter =
        group && group !== "" && group !== "null" ? group : null;
      if (groupFilter) query.group = groupFilter;
      if (cbsLocation) query.cbsLocation = cbsLocation;
      // For Branch Head Shepherd: ignore any explicit branch/group query params and
      // always build the query from their authenticated branch + the group filter.
      // This ensures null-group ("All Groups") sessions are always included.
      if (req.user.role === "Branch Head Shepherd" && req.user.branch) {
        // Always scope to this shepherd's branch — ignore any branch param from frontend
        const myBranch = req.user.branch;

        // Find all groups in this branch for QR-created records
        const branchGroupDocs = await Member.distinct("group", {
          branch: myBranch,
        }).catch(() => []);

        // Always clear any top-level branch/group that may have been set above,
        // since $or will fully control the branch/group matching.
        delete query.branch;
        delete query.group;

        if (groupFilter) {
          // Specific group selected: return sessions saved for that group OR
          // sessions saved for the whole branch (group: null) — both contain
          // this group's members when marked under "All Groups".
          query.$or = [
            { group: groupFilter, branch: myBranch },
            { group: null, branch: myBranch },
            { group: null, branch: null },
          ];
        } else {
          // All Groups: return every session for this branch including
          // Head Shepherd cross-branch (branch: null) records.
          query.$or = [
            { branch: myBranch },
            { group: { $in: branchGroupDocs.filter(Boolean) } },
            { branch: null },
          ];
        }
      } else if (
        (req.user.role === "Head Shepherd" ||
          req.user.role === "System Admin" ||
          coordReport) &&
        branch
      ) {
        // Head Shepherd / Coordinators querying a specific branch: return sessions
        // for that branch including null-group (All Groups) sessions.
        delete query.group;
        delete query.branch;
        if (groupFilter) {
          query.$or = [
            { group: groupFilter, branch: branch },
            { group: null, branch: branch },
            { group: null, branch: null },
          ];
        } else {
          query.$or = [{ branch: branch }, { branch: null }];
        }
      } else if (branch) {
        query.branch = branch;
      }

      if (date) {
        const start = new Date(date);
        start.setHours(0, 0, 0, 0);
        const end = new Date(start);
        end.setDate(end.getDate() + 1);
        query.date = { $gte: start, $lt: end };
      } else if (req.query.from || req.query.to) {
        // Optional explicit range: ?from=YYYY-MM-DD&to=YYYY-MM-DD
        const range = {};
        if (req.query.from) {
          const from = new Date(req.query.from);
          from.setHours(0, 0, 0, 0);
          range.$gte = from;
        }
        if (req.query.to) {
          const to = new Date(req.query.to);
          to.setHours(23, 59, 59, 999);
          range.$lte = to;
        }
        if (Object.keys(range).length) query.date = range;
      } else if (
        req.query.year &&
        String(req.query.year).toLowerCase() !== "all"
      ) {
        // ?year=2026 — load one year only (fast path for dashboards)
        const y = parseInt(req.query.year, 10);
        if (!isNaN(y) && y > 2000 && y < 2100) {
          query.date = {
            $gte: new Date(Date.UTC(y, 0, 1)),
            $lt: new Date(Date.UTC(y + 1, 0, 1)),
          };
        }
      } else if (
        !req.query.year ||
        String(req.query.year).toLowerCase() !== "all"
      ) {
        // PERFORMANCE: default to current calendar year so we never ship the
        // entire attendance history (with nested member records) on every load.
        const y = new Date().getFullYear();
        query.date = {
          $gte: new Date(Date.UTC(y, 0, 1)),
          $lt: new Date(Date.UTC(y + 1, 0, 1)),
        };
      }
      if (MEMBER_LEVEL_ROLES.includes(req.user.role) && !coordReport) {
        // Member who is also a CBS location leader viewing CBS: location register
        if (
          (type === "cbs" || query.type === "cbs") &&
          req.user.isCBSLeader &&
          req.user.assignedCBSLocation
        ) {
          query.type = "cbs";
          query.group = null;
          query.cbsLocation = req.user.assignedCBSLocation;
          delete query.$or;
        } else {
          const member = await Member.findOne({
            phoneNumber: req.user.phoneNumber,
          })
            .select("_id fullName group")
            .lean();
          if (member) {
            await ensureGroupSharedSessions(member.group, { background: true });
            query.$or = [
              { "records.memberId": member._id },
              { "records.memberName": member.fullName },
            ];
            if (member.group) {
              query.$or.push({
                group: member.group,
                type: { $in: SHARED_SESSION_TYPES },
              });
            }
            memberForDedupe = member;
          }
        }
      } else if (req.user.role === "Group Leader" && req.user.group) {
        // Pull any shared session this group is still missing before reading.
        await ensureGroupSharedSessions(req.user.group, { background: true });

        const requestedType = type || query.type || null;
        // isCBSOnlyLeader (global helper): Member-level user who is also CBS leader
        // Dual = Group Leader role + isCBSLeader (sees both location + group CBS)
        const dualGLCBS =
          req.user.isCBSLeader === true &&
          !!req.user.assignedCBSLocation &&
          req.user.role === "Group Leader" &&
          !!req.user.group;

        if (requestedType === "cbs") {
          // ── CBS for Group Leaders ──────────────────────────────────────────
          // Dual Group Leader + CBS location leader: return BOTH
          //   - location register (group:null, their assignedCBSLocation)
          //   - ministry-group CBS rows (group = their group)
          // Pure CBS-only (member role): only location register
          // Pure group leader (not CBS): only group-scoped CBS
          if (dualGLCBS) {
            query.type = "cbs";
            delete query.group;
            delete query.cbsLocation;
            delete query.$or;
            query.$or = [
              { group: null, cbsLocation: req.user.assignedCBSLocation },
              { group: req.user.group },
            ];
          } else if (
            isCBSOnlyLeader(req.user) ||
            (req.user.isCBSLeader && req.user.assignedCBSLocation)
          ) {
            query.type = "cbs";
            query.group = null;
            query.cbsLocation = req.user.assignedCBSLocation;
            delete query.$or;
          } else {
            // Pure group leader: group-scoped CBS only
            query.type = "cbs";
            query.group = req.user.group;
            delete query.$or;
            delete query.cbsLocation;
          }
          // PERF: do not seed shared CBS sessions on every GET — that scanned
          // ~40 days × every location/group and made the API multi-second.
          // Shared dates are created on write (POST/PUT attendance / QR scan).
        } else {
          // Fellowship / evangelism / other: group + null-group branch sessions
          const glBranchFilter = req.user.branch
            ? { branch: req.user.branch }
            : {};
          delete query.group;
          query.$or = [
            { group: req.user.group },
            { group: null, ...glBranchFilter },
            { group: null, branch: null },
          ];
        }
      }

      // Cap payload size. Nested records arrays are large; 800 sessions is plenty
      // for dashboards / registers within a year.
      const limit = Math.min(
        Math.max(parseInt(req.query.limit || "800", 10) || 800, 1),
        2000,
      );

      let q = Attendance.find(query).sort({ date: -1 }).limit(limit).lean();
      // Optional lightweight mode for cards/charts that only need session stats
      if (req.query.summary === "1" || req.query.summary === "true") {
        q = q.select(
          "type branch group cbsLocation date stats topic recordedByName createdAt",
        );
      }

      let records = await q;
      // Short private cache helps dropdowns / revisits without stale critical data
      // Registers change on every save — never let the browser serve a stale copy
      // (this made the CBS location card look empty right after marking).
      res.set("Cache-Control", "private, no-cache");

      // PERF/CORRECTNESS: do not recompute+rewrite CBS location docs on GET.
      // Stored records/stats from POST/PUT are the source of truth for the register.

      // Safety net: Group Leader (not CBS location leader) viewing CBS must only
      // ever see their own group's members — strip any leaked location registers.
      if (
        req.user.role === "Group Leader" &&
        req.user.group &&
        (type === "cbs" || query.type === "cbs") &&
        !(req.user.isCBSLeader && req.user.assignedCBSLocation)
      ) {
        const _groupMembers = await Member.find({ group: req.user.group })
          .select("_id fullName")
          .lean();
        const groupMemberIds = new Set(
          _groupMembers.map((m) => m._id.toString()),
        );
        const groupNames = new Set(_groupMembers.map((m) => m.fullName));
        records = records
          .filter((rec) => rec.group === req.user.group)
          .map((rec) => {
            const filtered = (rec.records || []).filter(
              (r) =>
                (r.memberId && groupMemberIds.has(r.memberId.toString())) ||
                groupNames.has(r.memberName),
            );
            const present = filtered.filter(
              (r) => r.status === "present",
            ).length;
            return {
              ...rec,
              records: filtered,
              stats: {
                total: filtered.length,
                present,
                absent: filtered.length - present,
                percentage:
                  filtered.length > 0
                    ? Math.round((present / filtered.length) * 100)
                    : 0,
              },
              // Show as group scope in history, not a foreign location dump
              cbsLocation: rec.cbsLocation || null,
              displayScope: req.user.group,
            };
          });
      }

      // A member must see ONE session per (type, day[, CBS location]) — never two
      // (e.g. after a group transfer, or when a Head Shepherd "All Groups" record
      // and a group record exist for the same day). Keep the record where they
      // were present, else the one for their current group, else the first.
      if (memberForDedupe && Array.isArray(records) && !req.query.summary) {
        const myId = String(memberForDedupe._id);
        // A shared session the member has no row in yet counts as "absent" for
        // them, so the session count they see matches everyone else's.
        records = records.map((rec) => {
          const has = (rec.records || []).some(
            (r) =>
              (r.memberId && String(r.memberId) === myId) ||
              r.memberName === memberForDedupe.fullName,
          );
          if (has) return rec;
          return {
            ...rec,
            records: [
              ...(rec.records || []),
              {
                memberId: memberForDedupe._id,
                memberName: memberForDedupe.fullName,
                status: "absent",
                checkInTime: null,
                scanMethod: "manual",
              },
            ],
          };
        });
        const pick = new Map();
        for (const rec of records) {
          // CBS: one session per day regardless of location. The location register
          // where he attended, his home register and his ministry-group mirror all
          // describe the SAME attendance — keying by location counted it 2-3 times.
          const key = `${rec.type}|${_sessionDayKey(rec.date)}`;
          const mine = (rec.records || []).find(
            (r) =>
              (r.memberId && String(r.memberId) === myId) ||
              r.memberName === memberForDedupe.fullName,
          );
          const score =
            (mine && mine.status === "present" ? 2 : 0) +
            (rec.group && rec.group === memberForDedupe.group ? 1 : 0);
          const cur = pick.get(key);
          if (!cur || score > cur.score) pick.set(key, { rec, score });
        }
        const keep = new Set([...pick.values()].map((v) => String(v.rec._id)));
        records = records.filter((r) => keep.has(String(r._id)));
      }
      res.set("Cache-Control", "private, no-cache");
      res.json(records);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

/**
 * normalizeCBSLocationRecords
 * Location registers should store: all PRESENTS (home + visitors) and ABSENT
 * home members only. Dropping hundreds of non-home absents keeps writes fast
 * and stats accurate.
 */
async function normalizeCBSLocationRecords(cbsLocation, records) {
  if (!cbsLocation || !Array.isArray(records)) return records || [];
  const mongoose = require("mongoose");
  const homeMembers = await Member.find({ cbsLocation })
    .select("_id fullName")
    .lean();

  const presentIds = new Set();
  const presentNames = new Set();
  const presents = [];
  for (const r of records) {
    if (!r || r.status !== "present") continue;
    let mid = r.memberId;
    if (mid && typeof mid === "object" && mid.toString) mid = mid.toString();
    if (mid && !mongoose.Types.ObjectId.isValid(mid)) mid = undefined;
    const name = r.memberName || "";
    presents.push({
      memberId: mid || undefined,
      memberName: name,
      status: "present",
      checkInTime: r.checkInTime ? new Date(r.checkInTime) : new Date(),
      scanMethod: r.scanMethod || "manual",
    });
    if (mid) presentIds.add(String(mid));
    if (name) presentNames.add(name);
  }
  const absents = [];
  for (const m of homeMembers) {
    const id = m._id.toString();
    if (presentIds.has(id) || presentNames.has(m.fullName)) continue;
    absents.push({
      memberId: m._id,
      memberName: m.fullName,
      status: "absent",
      checkInTime: null,
      scanMethod: "manual",
    });
  }
  return presents.concat(absents);
}

app.post("/api/attendance", authMiddleware, async (req, res) => {
  try {
    let { type, group, cbsLocation, date, records, branch, topic } = req.body;
    if (!type || !date || !records)
      return res.status(400).json({ error: "Missing required fields" });

    // CBS-only leaders: CBS register for their own assigned location only.
    if (isCBSOnlyLeader(req.user)) {
      if (type !== "cbs")
        return res.status(403).json({
          error: "CBS Location Leaders can only record CBS attendance",
        });
      if (!req.user.assignedCBSLocation)
        return res
          .status(403)
          .json({ error: "No CBS location assigned to your account" });
      cbsLocation = req.user.assignedCBSLocation;
      req.body.cbsLocation = cbsLocation;
    }

    // Normalize to calendar day (UTC) so duplicate checks are consistent
    const dayStart = new Date(date);
    dayStart.setUTCHours(0, 0, 0, 0);
    const dayEnd = new Date(dayStart);
    dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);

    const resolvedGroup =
      group && group !== "all" && group !== "All" && group !== ""
        ? group
        : null;
    const resolvedBranch = branch || req.user.branch || null;

    // ── Never persist "all groups" as a single Attendance with group=null ──
    // When shepherds mark without specifying a group, split records by each
    // member's own group and save one Attendance document per group.
    if (
      !resolvedGroup &&
      (type === "fellowship" || type === "evangelism") &&
      Array.isArray(records) &&
      records.length
    ) {
      // Resolve each record's group from the Member collection if missing
      const memberIds = records.map((r) => r.memberId).filter(Boolean);
      const members = await Member.find({ _id: { $in: memberIds } })
        .select("_id group branch fullName")
        .lean();
      const memberMap = {};
      members.forEach((m) => {
        memberMap[m._id.toString()] = m;
      });

      const byGroup = {};
      for (const r of records) {
        const mid = r.memberId ? r.memberId.toString() : null;
        const m = mid ? memberMap[mid] : null;
        const gName = m?.group || r.group || null;
        if (!gName) continue; // skip members without a group
        if (!byGroup[gName])
          byGroup[gName] = { records: [], branch: m?.branch || resolvedBranch };
        byGroup[gName].records.push({
          ...r,
          checkInTime: r.checkInTime ? new Date(r.checkInTime) : new Date(),
        });
      }

      // Save each group in parallel so shepherd "All Groups" marks stay fast
      const createdList = (
        await Promise.all(
          Object.entries(byGroup).map(async ([gName, payload]) => {
            const existingForGroup = await Attendance.findOne({
              type,
              group: gName,
              date: { $gte: dayStart, $lt: dayEnd },
            });
            if (existingForGroup) {
              for (const r of payload.records) {
                const er = existingForGroup.records.find(
                  (x) =>
                    (x.memberId &&
                      r.memberId &&
                      x.memberId.toString() === r.memberId.toString()) ||
                    x.memberName === r.memberName,
                );
                if (er) {
                  er.status = r.status;
                  er.checkInTime = r.checkInTime;
                  er.scanMethod = r.scanMethod || "manual";
                } else {
                  existingForGroup.records.push(r);
                }
              }
              const total = existingForGroup.records.length;
              const present = existingForGroup.records.filter(
                (x) => x.status === "present",
              ).length;
              existingForGroup.stats = {
                total,
                present,
                absent: total - present,
                percentage: total > 0 ? Math.round((present / total) * 100) : 0,
              };
              await existingForGroup.save();
              return existingForGroup;
            }
            const total = payload.records.length;
            const present = payload.records.filter(
              (x) => x.status === "present",
            ).length;
            const att = new Attendance({
              type,
              group: gName,
              branch: payload.branch,
              date: dayStart,
              records: payload.records,
              stats: {
                total,
                present,
                absent: total - present,
                percentage: total > 0 ? Math.round((present / total) * 100) : 0,
              },
              recordedBy: req.user._id,
              recordedByName: req.user.fullName,
            });
            await att.save();
            return att;
          }),
        )
      ).filter(Boolean);
      // Background: shared sessions + QR for all groups (do not block save UI)
      if (createdList.length) {
        const bgList = createdList;
        const bgType = type;
        const bgDay = dayStart;
        const bgBranch =
          resolvedBranch || req.user.branch || "MOR Head Quarter";
        const bgUser = req.user;
        setImmediate(() => {
          (async () => {
            try {
              await propagateSharedSessionToAllGroups(bgList[0]);
            } catch (e) {
              console.error("all-groups propagate:", e.message);
            }
            try {
              await ensurePerGroupQRSessions({
                type: bgType,
                date: bgDay,
                createdBy: bgUser._id,
                createdByName: bgUser.fullName,
                branch: bgBranch,
                preferredGroup: null,
              });
            } catch (qrErr) {
              console.error("Auto QR after all-groups manual:", qrErr.message);
            }
            for (const att of bgList) {
              try {
                await syncAttendanceToQRScans(att);
              } catch (e) {
                console.error("syncAttendanceToQRScans all-groups:", e.message);
              }
            }
          })().catch((e) => console.error("all-groups bg:", e.message));
        });
      }
      await logActivity(
        `recorded ${type} attendance (all groups → per group)`,
        req.user,
      );
      return res.status(201).json({
        message: "Attendance saved per group",
        count: createdList.length,
        sessions: createdList,
      });
    }

    // Prevent duplicate session for the same type + group + date
    const existingForGroup = await Attendance.findOne({
      type,
      group: resolvedGroup,
      date: { $gte: dayStart, $lt: dayEnd },
      ...(type === "cbs" && cbsLocation ? { cbsLocation } : {}),
    }).lean();
    if (existingForGroup) {
      return res.status(409).json({
        error:
          "This date already exist select it from the date dropdown to continue with it attendance.",
        existingId: existingForGroup._id,
      });
    }

    // If this calendar date already exists for this type (any group/branch),
    // the client should have selected it from the shared date dropdown rather
    // than treating it as a brand-new session from the date picker.
    // We still ALLOW creating this group's record so every group can mark
    // their members for the shared session date — only the error message is
    // returned when the client explicitly flags forceNewSession.
    if (req.body.forceNewSession === true) {
      const anyExisting = await Attendance.findOne({
        type,
        date: { $gte: dayStart, $lt: dayEnd },
        ...(type === "cbs" && cbsLocation ? { cbsLocation } : {}),
      }).lean();
      if (anyExisting) {
        return res.status(409).json({
          error:
            "This date already exist select it from the date dropdown to continue with it attendance.",
        });
      }
    }

    // CBS location register: compact records (presents + home absents only)
    let saveRecords = records;
    if (type === "cbs" && !resolvedGroup && cbsLocation) {
      try {
        saveRecords = await normalizeCBSLocationRecords(cbsLocation, records);
      } catch (e) {
        console.error("normalizeCBSLocationRecords:", e.message);
        saveRecords = records;
      }
    }

    const total = saveRecords.length;
    const present = saveRecords.filter((r) => r.status === "present").length;
    const topicStr =
      topic != null && String(topic).trim()
        ? String(topic).trim().slice(0, 500)
        : null;
    const attendance = new Attendance({
      type,
      // Never store "all" — resolvedGroup is null only for CBS location scope
      group: resolvedGroup,
      cbsLocation: type === "cbs" ? cbsLocation : undefined,
      branch: resolvedBranch,
      date: dayStart,
      topic: topicStr,
      records: saveRecords.map((r) => {
        let mid = r.memberId;
        if (mid && typeof mid === "object" && mid.toString)
          mid = mid.toString();
        if (mid && !require("mongoose").Types.ObjectId.isValid(mid))
          mid = undefined;
        return {
          memberId: mid || undefined,
          memberName: r.memberName,
          status: r.status === "present" ? "present" : "absent",
          checkInTime:
            r.status === "present"
              ? r.checkInTime
                ? new Date(r.checkInTime)
                : new Date()
              : null,
          scanMethod: r.scanMethod || "manual",
        };
      }),
      stats: {
        total,
        present,
        absent: total - present,
        percentage: total > 0 ? Math.round((present / total) * 100) : 0,
      },
      recordedBy: req.user._id,
      recordedByName: req.user.fullName,
    });
    await attendance.save();
    console.log(
      `[attendance POST] type=${type} present=${present}/${total} group=${resolvedGroup} cbs=${cbsLocation || ""}`,
    );

    // Mirror CBS into members' ministry groups. This is awaited INSIDE the
    // background chain below (before shared-session seeding) so the mirror and
    // propagateSharedCBS can never race and create two group docs for one day.
    const cbsMirrorPayload =
      type === "cbs" && Array.isArray(saveRecords) && saveRecords.length
        ? {
            date: dayStart,
            records: saveRecords,
            cbsLocation,
            recordedBy: req.user._id,
            recordedByName: req.user.fullName,
            branch: resolvedBranch,
            onlyPresent: true,
          }
        : null;

    // Background: shared sessions, QR codes, location seeding (do not block UI)
    const bgAttendance = attendance;
    const bgType = type;
    const bgDayStart = dayStart;
    const bgCbsLocation = cbsLocation;
    const bgResolvedGroup = resolvedGroup;
    const bgResolvedBranch = resolvedBranch;
    const bgUser = req.user;
    setImmediate(() => {
      (async () => {
        if (cbsMirrorPayload) {
          try {
            await mirrorCBSToMinistryGroups(cbsMirrorPayload);
          } catch (mirrorErr) {
            console.error("CBS mirror to groups:", mirrorErr.message);
          }
        }
        try {
          await propagateSharedSessionToAllGroups(bgAttendance);
        } catch (e) {
          console.error(
            "propagateSharedSessionToAllGroups after POST:",
            e.message,
          );
        }
        if (
          bgType === "fellowship" ||
          bgType === "evangelism" ||
          bgType === "cbs"
        ) {
          try {
            const prefer =
              bgResolvedGroup ||
              (bgUser.role === "Group Leader" ? bgUser.group : null);
            await ensurePerGroupQRSessions({
              type: bgType,
              date: bgDayStart,
              cbsLocation: bgType === "cbs" ? bgCbsLocation : null,
              createdBy: bgUser._id,
              createdByName: bgUser.fullName,
              branch: bgResolvedBranch || bgUser.branch || "MOR Head Quarter",
              preferredGroup: prefer,
            });
          } catch (qrErr) {
            console.error(
              "Auto QR generate after manual attendance:",
              qrErr.message,
            );
          }
        }
        if (bgType === "cbs") {
          try {
            await propagateSharedCBS(bgAttendance);
          } catch (e) {
            console.error("propagateSharedCBS after POST:", e.message);
          }
        }
        try {
          await syncAttendanceToQRScans(bgAttendance);
        } catch (syncErr) {
          console.error("syncAttendanceToQRScans after POST:", syncErr.message);
        }
      })().catch((e) =>
        console.error("POST attendance background:", e.message),
      );
    });

    await logActivity(`recorded ${type} attendance`, req.user);
    res.status(201).json(attendance);
  } catch (error) {
    console.error("POST /api/attendance error:", error);
    res.status(500).json({ error: "Server error" });
  }
});

app.put("/api/attendance/:id", authMiddleware, async (req, res) => {
  try {
    const { records, topic } = req.body;
    const attendance = await Attendance.findById(req.params.id);
    if (!attendance)
      return res.status(404).json({ error: "Attendance record not found" });
    if (
      isCBSOnlyLeader(req.user) &&
      (attendance.type !== "cbs" ||
        !req.user.assignedCBSLocation ||
        attendance.cbsLocation !== req.user.assignedCBSLocation)
    )
      return res.status(403).json({
        error: "You can only edit CBS attendance for your own location",
      });
    if (topic !== undefined) {
      attendance.topic =
        topic != null && String(topic).trim()
          ? String(topic).trim().slice(0, 500)
          : null;
    }
    if (records === undefined) {
      await attendance.save();
      // Mirror topic to same-day CBS sessions when only topic is updated
      if (topic !== undefined && attendance.type === "cbs" && attendance.date) {
        try {
          const dayStart = new Date(attendance.date);
          dayStart.setUTCHours(0, 0, 0, 0);
          const dayEnd = new Date(dayStart);
          dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);
          await Attendance.updateMany(
            {
              type: "cbs",
              date: { $gte: dayStart, $lt: dayEnd },
              _id: { $ne: attendance._id },
            },
            { $set: { topic: attendance.topic } },
          );
        } catch (e) {
          console.error("mirror CBS topic (PUT topic-only):", e.message);
        }
      }
      return res.json(attendance);
    }
    let putRecords = records;
    if (
      attendance.type === "cbs" &&
      !attendance.group &&
      attendance.cbsLocation
    ) {
      try {
        putRecords = await normalizeCBSLocationRecords(
          attendance.cbsLocation,
          records,
        );
      } catch (e) {
        console.error("normalizeCBSLocationRecords PUT:", e.message);
      }
    }
    const prevPresentIds = (attendance.records || [])
      .filter((r) => r.status === "present" && r.memberId)
      .map((r) => r.memberId.toString());
    attendance.records = putRecords.map((r) => ({
      memberId: r.memberId,
      memberName: r.memberName,
      status: r.status === "present" ? "present" : "absent",
      checkInTime:
        r.status === "present"
          ? r.checkInTime
            ? new Date(r.checkInTime)
            : new Date()
          : null,
      scanMethod: r.scanMethod || "manual",
    }));
    const total = attendance.records.length,
      present = attendance.records.filter((r) => r.status === "present").length;
    attendance.stats = {
      total,
      present,
      absent: total - present,
      percentage: total > 0 ? Math.round((present / total) * 100) : 0,
    };
    attendance.markModified("records");
    attendance.markModified("stats");
    await attendance.save();

    // When a topic was provided on a full register save, mirror it to other
    // same-day CBS sessions so history and comprehensive reports pick it up.
    if (topic !== undefined && attendance.type === "cbs" && attendance.date) {
      try {
        const dayStart = new Date(attendance.date);
        dayStart.setUTCHours(0, 0, 0, 0);
        const dayEnd = new Date(dayStart);
        dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);
        await Attendance.updateMany(
          {
            type: "cbs",
            date: { $gte: dayStart, $lt: dayEnd },
            _id: { $ne: attendance._id },
          },
          { $set: { topic: attendance.topic } },
        );
      } catch (e) {
        console.error("mirror CBS topic (PUT full):", e.message);
      }
    }

    // Mirror runs first inside the background chain below (no race with seeding).
    // Only location registers (group == null) are mirrored; a group-scoped CBS
    // doc is already that group's own record.
    const putMirrorPayload =
      attendance.type === "cbs" && !attendance.group
        ? {
            date: attendance.date,
            records: attendance.records || [],
            cbsLocation: attendance.cbsLocation,
            recordedBy: req.user._id,
            recordedByName: req.user.fullName,
            branch: attendance.branch,
            onlyPresent: false,
            undoIds: prevPresentIds,
          }
        : null;

    // Background: shared sessions, QR, location seeding
    const bgAtt = attendance;
    const bgUserPut = req.user;
    setImmediate(() => {
      (async () => {
        if (putMirrorPayload) {
          try {
            await mirrorCBSToMinistryGroups(putMirrorPayload);
          } catch (e) {
            console.error("mirrorCBS after PUT:", e.message);
          }
        }
        try {
          await propagateSharedSessionToAllGroups(bgAtt);
        } catch (e) {
          console.error("propagate after PUT:", e.message);
        }
        if (bgAtt.type === "cbs") {
          try {
            await propagateSharedCBS(bgAtt);
          } catch (e) {
            console.error("propagateSharedCBS after PUT:", e.message);
          }
        }
        if (
          bgAtt.type === "fellowship" ||
          bgAtt.type === "evangelism" ||
          bgAtt.type === "cbs"
        ) {
          try {
            await ensurePerGroupQRSessions({
              type: bgAtt.type,
              date: bgAtt.date,
              cbsLocation: bgAtt.type === "cbs" ? bgAtt.cbsLocation : null,
              createdBy: bgUserPut._id,
              createdByName: bgUserPut.fullName,
              branch: bgAtt.branch || bgUserPut.branch || "MOR Head Quarter",
              preferredGroup:
                bgAtt.group ||
                (bgUserPut.role === "Group Leader" ? bgUserPut.group : null),
            });
          } catch (e) {
            console.error("ensurePerGroupQR after PUT:", e.message);
          }
        }
        try {
          await syncAttendanceToQRScans(bgAtt);
        } catch (e) {
          console.error("syncAttendanceToQRScans after PUT:", e.message);
        }
      })().catch((e) => console.error("PUT attendance background:", e.message));
    });

    res.json(attendance);
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== DASHBOARD ROUTES — FIX #1: Branch filtering for Head Shepherd ==========

// PATCH /api/attendance/:id/topic — set/update CBS (or any) session topic without touching records
app.patch("/api/attendance/:id/topic", authMiddleware, async (req, res) => {
  try {
    const attendance = await Attendance.findById(req.params.id);
    if (!attendance)
      return res.status(404).json({ error: "Attendance record not found" });
    if (
      isCBSOnlyLeader(req.user) &&
      (attendance.type !== "cbs" ||
        !req.user.assignedCBSLocation ||
        attendance.cbsLocation !== req.user.assignedCBSLocation)
    )
      return res.status(403).json({
        error: "You can only edit CBS attendance for your own location",
      });
    const raw = req.body?.topic;
    const topicStr =
      raw != null && String(raw).trim()
        ? String(raw).trim().slice(0, 500)
        : null;
    attendance.topic = topicStr;
    await attendance.save();

    // For CBS: mirror topic onto other location/group sessions on the same calendar day
    // so history and comprehensive reports see the topic regardless of which row is used.
    if (attendance.type === "cbs" && attendance.date) {
      try {
        const dayStart = new Date(attendance.date);
        dayStart.setUTCHours(0, 0, 0, 0);
        const dayEnd = new Date(dayStart);
        dayEnd.setUTCDate(dayEnd.getUTCDate() + 1);
        await Attendance.updateMany(
          {
            type: "cbs",
            date: { $gte: dayStart, $lt: dayEnd },
            _id: { $ne: attendance._id },
          },
          { $set: { topic: topicStr } },
        );
      } catch (e) {
        console.error("mirror CBS topic:", e.message);
      }
    }

    await logActivity(
      topicStr
        ? `set CBS topic for ${attendance.cbsLocation || attendance.group || "session"}: ${topicStr.slice(0, 80)}`
        : `cleared session topic`,
      req.user,
    );
    res.json(attendance);
  } catch (error) {
    console.error("PATCH /api/attendance/:id/topic:", error);
    res.status(500).json({ error: "Server error" });
  }
});

app.get(
  "/api/dashboard/stats",
  authMiddleware,
  perf.cached(["Member", "Group", "CBSLocation"]),
  async (req, res) => {
    try {
      let memberQuery = {},
        stewardQuery = { isSteward: true },
        groupQuery = {};

      if (req.user.role === "Group Leader" && req.user.group) {
        memberQuery.group = req.user.group;
        stewardQuery.group = req.user.group;
        groupQuery.name = req.user.group;
      } else if (req.user.role === "Branch Head Shepherd" && req.user.branch) {
        memberQuery.branch = req.user.branch;
        stewardQuery.branch = req.user.branch;
        groupQuery.branch = req.user.branch;
      } else if (MEMBER_LEVEL_ROLES.includes(req.user.role)) {
        return res.json({
          totalMembers: 1,
          activeGroups: 0,
          totalStewards: 0,
          totalCBSLocations: 0,
          groupPerformance: [],
        });
      } else {
        // Head Shepherd or System Admin — respect the branch query param
        if (req.query.branch && req.query.branch !== "all") {
          memberQuery.branch = req.query.branch;
          stewardQuery.branch = req.query.branch;
          groupQuery.branch = req.query.branch;
        }
      }

      const [totalMembers, totalStewards, groups, totalCBSLocations] =
        await Promise.all([
          Member.countDocuments(memberQuery),
          Member.countDocuments(stewardQuery),
          Group.find(groupQuery).lean(),
          CBSLocation.countDocuments(
            req.user.role === "Branch Head Shepherd" && req.user.branch
              ? { branch: req.user.branch }
              : groupQuery.branch
                ? { branch: groupQuery.branch }
                : {},
          ),
        ]);

      const groupPerformance = [];
      if (groups.length > 0) {
        // Single aggregation instead of N Member.find() calls in a loop
        const groupNames = groups.map((g) => g.name);
        const memberAgg = await Member.aggregate([
          { $match: { group: { $in: groupNames } } },
          {
            $group: {
              _id: "$group",
              memberCount: { $sum: 1 },
              stewardCount: { $sum: { $cond: ["$isSteward", 1, 0] } },
              intenseLeaderCount: {
                $sum: {
                  $cond: [{ $eq: ["$membershipStatus", "Intense"] }, 1, 0],
                },
              },
            },
          },
        ]);
        const memberAggMap = {};
        memberAgg.forEach((r) => {
          memberAggMap[r._id] = r;
        });
        for (const group of groups) {
          const agg = memberAggMap[group.name] || {
            memberCount: 0,
            stewardCount: 0,
            intenseLeaderCount: 0,
          };
          groupPerformance.push({
            name: group.name,
            memberCount: agg.memberCount,
            stewardCount: agg.stewardCount,
            intenseLeaderCount: agg.intenseLeaderCount,
          });
        }
      }

      res.json({
        totalMembers,
        activeGroups: groups.length,
        totalStewards,
        totalCBSLocations,
        groupPerformance,
      });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== GROUPS ROUTES ==========
// Optional auth middleware — reads token if present, allows public access if not
const optionalAuth = async (req, res, next) => {
  try {
    const token = req.header("Authorization")?.replace("Bearer ", "");
    if (token) {
      const decoded = jwt.verify(token, process.env.JWT_SECRET);
      req.user = await perf.loadUser(decoded.userId, () =>
        User.findById(decoded.userId).select("-password").lean(),
      );
    }
  } catch (_) {}
  next();
};

app.get(
  "/api/groups",
  optionalAuth,
  perf.cached(["Group", "Member"]),
  async (req, res) => {
    try {
      const query = {};
      if (req.query.branch) {
        query.branch = req.query.branch;
      } else if (req.user && req.user.role === "Branch Head Shepherd") {
        query.branch = req.user.branch;
      }
      const memberQuery = query.branch ? { branch: query.branch } : {};
      // Count inside MongoDB (one small result) instead of shipping every member
      // to Node and filtering the whole list four times per group.
      const [groups, countRows] = await Promise.all([
        Group.find(query).lean(),
        Member.aggregate([
          { $match: memberQuery },
          {
            $group: {
              _id: "$group",
              memberCount: { $sum: 1 },
              stewardCount: {
                $sum: { $cond: [{ $eq: ["$isSteward", true] }, 1, 0] },
              },
              intenseLeaderCount: {
                $sum: {
                  $cond: [{ $eq: ["$membershipStatus", "Intense"] }, 1, 0],
                },
              },
              consistentCount: {
                $sum: {
                  $cond: [{ $eq: ["$membershipStatus", "Consistent"] }, 1, 0],
                },
              },
            },
          },
        ]),
      ]);
      const counts = new Map(countRows.map((r) => [r._id, r]));
      const groupsWithCounts = groups.map((group) => {
        const c = counts.get(group.name);
        return {
          ...group,
          memberCount: c ? c.memberCount : 0,
          stewardCount: c ? c.stewardCount : 0,
          intenseLeaderCount: c ? c.intenseLeaderCount : 0,
          consistentCount: c ? c.consistentCount : 0,
        };
      });
      res.json(groupsWithCounts);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.post(
  "/api/groups",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const { name, description, leaderId, branch } = req.body;
      if (!name)
        return res.status(400).json({ error: "Group name is required" });
      if (await Group.findOne({ name }))
        return res.status(400).json({ error: "Group already exists" });
      let leaderInfo = {};
      if (leaderId) {
        let leaderUser =
          (await User.findById(leaderId)) ||
          (await User.findOne({
            phoneNumber: (await Member.findById(leaderId))?.phoneNumber,
          }));
        if (leaderUser) {
          leaderInfo = {
            leader: leaderUser._id,
            leaderName: leaderUser.fullName,
            leaderPhone: leaderUser.phoneNumber,
          };
          await User.findByIdAndUpdate(leaderUser._id, {
            isGroupLeader: true,
            role: "Group Leader",
          });
        }
      }
      const group = new Group({
        name,
        branch: branch || req.user.branch || "MOR Head Quarter",
        description: description || `${name} Ministry Group`,
        isActive: true,
        memberCount: 0,
        ...leaderInfo,
      });
      await group.save();
      // A brand-new group must immediately inherit every session that already
      // exists (all members absent) so its session count matches other groups.
      syncSharedSessions(group.name).catch(() => {});
      await logActivity(`created group "${name}"`, req.user);
      res.status(201).json(group);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.put(
  "/api/groups/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const { name, description, leaderId, assistantLeaderId } = req.body;
      const group = await Group.findById(req.params.id);
      if (!group) return res.status(404).json({ error: "Group not found" });
      // Branch Head Shepherd can only update groups in their own branch
      if (
        req.user.role === "Branch Head Shepherd" &&
        group.branch !== req.user.branch
      )
        return res
          .status(403)
          .json({ error: "You can only update groups in your own branch" });
      if (name) group.name = name;
      if (description !== undefined) group.description = description;
      const resolveToUser = async (id) => {
        if (!id) return null;
        return (
          (await User.findById(id)) ||
          (await User.findOne({
            phoneNumber: (await Member.findById(id))?.phoneNumber,
          }))
        );
      };
      if (leaderId !== undefined) {
        const u = await resolveToUser(leaderId);
        if (u) {
          group.leader = u._id;
          group.leaderName = u.fullName;
          group.leaderPhone = u.phoneNumber;
          await User.findByIdAndUpdate(u._id, {
            isGroupLeader: true,
            role: "Group Leader",
            group: group.name,
          });
          await Member.findOneAndUpdate(
            { phoneNumber: u.phoneNumber },
            { isGroupLeader: true, group: group.name },
            { runValidators: false },
          );
        } else if (!leaderId) {
          group.leader = null;
          group.leaderName = null;
          group.leaderPhone = null;
        }
      }
      if (assistantLeaderId !== undefined) {
        const u = await resolveToUser(assistantLeaderId);
        if (u) {
          group.assistantLeader = u._id;
          group.assistantLeaderName = u.fullName;
          group.assistantLeaderPhone = u.phoneNumber;
          await User.findByIdAndUpdate(u._id, {
            isGroupLeader: true,
            role: "Group Leader",
            group: group.name,
          });
        } else if (!assistantLeaderId) {
          group.assistantLeader = null;
          group.assistantLeaderName = null;
          group.assistantLeaderPhone = null;
        }
      }
      await group.save();
      res.json(group);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.delete(
  "/api/groups/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const group = await Group.findById(req.params.id);
      if (!group) return res.status(404).json({ error: "Group not found" });
      // Branch Head Shepherd can only delete groups in their own branch
      if (
        req.user.role === "Branch Head Shepherd" &&
        group.branch !== req.user.branch
      )
        return res
          .status(403)
          .json({ error: "You can only delete groups in your own branch" });
      await Group.findByIdAndDelete(req.params.id);
      res.json({ message: "Group deleted successfully" });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== CBS LOCATIONS ==========
app.get(
  "/api/cbs-locations",
  optionalAuth,
  perf.cached(["CBSLocation"]),
  async (req, res) => {
    try {
      const query = {};
      if (req.query.branch) {
        query.branch = req.query.branch;
      } else if (req.user?.role === "Branch Head Shepherd" && req.user.branch) {
        // Auto-scope to the shepherd's branch so they only see their own locations
        query.branch = req.user.branch;
      }
      res.json(await CBSLocation.find(query));
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.post(
  "/api/cbs-locations",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const { name, leaderId, associatedGroups, branch } = req.body;
      if (await CBSLocation.findOne({ name }))
        return res.status(400).json({ error: "CBS location already exists" });
      let leaderInfo = {};
      if (leaderId) {
        let leader = await User.findById(leaderId);
        if (!leader) {
          const lm = await Member.findById(leaderId);
          if (lm) leader = await User.findOne({ phoneNumber: lm.phoneNumber });
        }
        if (leader) {
          leaderInfo = {
            leader: leader._id,
            leaderName: leader.fullName,
            leaderPhone: leader.phoneNumber,
          };
          await User.findByIdAndUpdate(leader._id, {
            isCBSLeader: true,
            assignedCBSLocation: name,
          });
          await Member.findOneAndUpdate(
            { phoneNumber: leader.phoneNumber },
            { isCBSLeader: true, assignedCBSLocation: name },
          );
        }
      }
      const location = new CBSLocation({
        name,
        branch: branch || req.user.branch || "MOR Head Quarter",
        associatedGroups: associatedGroups || [],
        status: "Active",
        ...leaderInfo,
      });
      await location.save();
      res.status(201).json(location);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.put("/api/cbs-locations/:id", authMiddleware, async (req, res) => {
  try {
    const location = await CBSLocation.findById(req.params.id);
    if (!location)
      return res.status(404).json({ error: "CBS location not found" });
    const { name, leaderId, status } = req.body;
    if (name) location.name = name;
    if (status) location.status = status;
    if (leaderId) {
      let leaderUser = await User.findById(leaderId);
      if (!leaderUser) {
        const lm = await Member.findById(leaderId);
        if (lm)
          leaderUser = await User.findOne({ phoneNumber: lm.phoneNumber });
      }
      if (leaderUser) {
        // Clear previous location leader flags (if different person)
        if (
          location.leader &&
          location.leader.toString() !== leaderUser._id.toString()
        ) {
          const prev = await User.findById(location.leader);
          if (prev) {
            await User.findByIdAndUpdate(prev._id, {
              isCBSLeader: false,
              assignedCBSLocation: null,
            });
            await Member.findOneAndUpdate(
              { phoneNumber: prev.phoneNumber },
              { isCBSLeader: false, assignedCBSLocation: null },
            );
          }
        }
        location.leader = leaderUser._id;
        location.leaderName = leaderUser.fullName;
        location.leaderPhone = leaderUser.phoneNumber;
        await User.findByIdAndUpdate(leaderUser._id, {
          isCBSLeader: true,
          assignedCBSLocation: location.name,
        });
        await Member.findOneAndUpdate(
          { phoneNumber: leaderUser.phoneNumber },
          { isCBSLeader: true, assignedCBSLocation: location.name },
        );
      }
    } else if (leaderId === "" || leaderId === null) {
      // Unassign: clear flags on the outgoing leader
      if (location.leader) {
        const prev = await User.findById(location.leader);
        if (prev) {
          await User.findByIdAndUpdate(prev._id, {
            isCBSLeader: false,
            assignedCBSLocation: null,
          });
          await Member.findOneAndUpdate(
            { phoneNumber: prev.phoneNumber },
            { isCBSLeader: false, assignedCBSLocation: null },
          );
        }
      }
      location.leader = null;
      location.leaderName = null;
      location.leaderPhone = null;
    }
    await location.save();
    res.json(location);
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.delete(
  "/api/cbs-locations/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const loc = await CBSLocation.findByIdAndDelete(req.params.id);
      if (!loc)
        return res.status(404).json({ error: "CBS location not found" });
      res.json({ message: "CBS location deleted successfully" });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== BRANCHES ==========
// ========== PERFORMANCE CRITERIA ==========
const CRITERIA_ACTIVITIES = ["fellowship", "cbs", "evangelism"];
const CRITERIA_ACTIVITY_LABEL = {
  fellowship: "Fellowship",
  cbs: "CBS",
  evangelism: "Evangelism",
};
const CRITERIA_FIELDS = {
  perSession: {
    label: "Minimum members per session",
    max: 100000,
    integer: true,
  },
  perQuarter: {
    label: "Members expected per quarter",
    max: 10000000,
    integer: true,
  },
  weeklyAvgScore: { label: "Weekly average score", max: 100, integer: false },
  quarterlyAvgScore: {
    label: "Quarterly average score",
    max: 100,
    integer: false,
  },
};

// Validates a PUT body. Blank / null = "no target". Returns { data } or { error }.
function validateCriteriaPayload(body) {
  if (!body || typeof body !== "object" || Array.isArray(body))
    return { error: "Invalid request" };
  const out = {};
  let any = false;
  for (const act of CRITERIA_ACTIVITIES) {
    if (body[act] === undefined) continue;
    any = true;
    const src = body[act] && typeof body[act] === "object" ? body[act] : {};
    const label = CRITERIA_ACTIVITY_LABEL[act];
    const clean = {};
    for (const [field, spec] of Object.entries(CRITERIA_FIELDS)) {
      const raw = src[field];
      if (raw === undefined || raw === null || raw === "") {
        clean[field] = null;
        continue;
      }
      const where = `${label} - ${spec.label}`;
      if (typeof raw !== "number" && typeof raw !== "string")
        return { error: `${where} must be a number` };
      const n = typeof raw === "number" ? raw : Number(raw.trim());
      if (!Number.isFinite(n)) return { error: `${where} must be a number` };
      if (n < 0) return { error: `${where} cannot be negative` };
      if (spec.integer && !Number.isInteger(n))
        return { error: `${where} must be a whole number` };
      if (n > spec.max)
        return { error: `${where} cannot be more than ${spec.max}` };
      clean[field] = spec.integer ? n : Math.round(n * 10) / 10;
    }
    if (
      clean.perSession !== null &&
      clean.perQuarter !== null &&
      clean.perQuarter < clean.perSession
    ) {
      return {
        error: `${label}: the full-quarter total (${clean.perQuarter}) cannot be less than the per-session minimum (${clean.perSession})`,
      };
    }
    out[act] = clean;
  }
  if (!any) return { error: "Nothing to save" };
  return { data: out };
}

// Always answers with the same shape, even before anything has been saved.
function shapeCriteria(doc) {
  const d = doc || {};
  const shaped = {};
  for (const act of CRITERIA_ACTIVITIES) {
    const src = d[act] || {};
    shaped[act] = {};
    for (const field of Object.keys(CRITERIA_FIELDS))
      shaped[act][field] = src[field] == null ? null : src[field];
  }
  const ft = d.firstTimerMinAttendance;
  shaped.firstTimerMinAttendance =
    ft == null || !Number.isFinite(Number(ft))
      ? 3
      : Math.max(1, Math.min(12, Math.floor(Number(ft))));
  shaped.updatedAt = d.updatedAt || null;
  shaped.updatedByName = d.updatedByName || null;
  return shaped;
}

// Everyone signed in can READ the targets (group leaders will see what is expected).
app.get(
  "/api/criteria",
  authMiddleware,
  perf.cached(["Criteria"]),
  async (req, res) => {
    try {
      const doc = await Criteria.findOne({ key: "global" }).lean();
      res.set("Cache-Control", "no-store");
      res.json(shapeCriteria(doc));
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// Only the Head Shepherd (and System Admin) can SET them.
app.put(
  "/api/criteria",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      // Allow saving only firstTimerMinAttendance without activity targets
      const body = req.body || {};
      let v = { data: {} };
      const hasActivity = CRITERIA_ACTIVITIES.some(
        (a) => body[a] !== undefined,
      );
      if (hasActivity) {
        v = validateCriteriaPayload(body);
        if (v.error) return res.status(400).json({ error: v.error });
      } else if (body.firstTimerMinAttendance === undefined) {
        return res.status(400).json({ error: "Nothing to save" });
      }
      const $set = {
        updatedBy: req.user._id,
        updatedByName: req.user.fullName,
        updatedAt: new Date(),
      };
      for (const act of Object.keys(v.data)) $set[act] = v.data[act];
      if (body.firstTimerMinAttendance !== undefined) {
        const raw = body.firstTimerMinAttendance;
        if (raw === null || raw === "") {
          $set.firstTimerMinAttendance = 3;
        } else {
          const n = typeof raw === "number" ? raw : Number(String(raw).trim());
          if (!Number.isFinite(n) || !Number.isInteger(n) || n < 1 || n > 12) {
            return res.status(400).json({
              error:
                "First Timer attendance criterion must be a whole number between 1 and 12",
            });
          }
          $set.firstTimerMinAttendance = n;
        }
      }
      const doc = await Criteria.findOneAndUpdate(
        { key: "global" },
        { $set },
        { upsert: true, new: true, lean: true },
      );
      await logActivity("updated the performance criteria", req.user);
      res.json(shapeCriteria(doc));
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.get("/api/branches", perf.cached(["Branch"]), async (req, res) => {
  try {
    const branches = await Branch.find();
    res.json(branches);
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.post(
  "/api/branches",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const { name, description } = req.body;
      if (!name)
        return res.status(400).json({ error: "Branch name is required" });
      if (await Branch.findOne({ name }))
        return res.status(400).json({ error: "Branch already exists" });
      const branch = new Branch({
        name,
        description: description || `${name} Branch`,
        isActive: true,
      });
      await branch.save();
      await logActivity(`created branch "${name}"`, req.user);
      res.status(201).json(branch);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== FIX #4: Branch Shepherd Assignment — saves name to DB + updates User table ==========
app.put(
  "/api/branches/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const branch = await Branch.findById(req.params.id);
      if (!branch) return res.status(404).json({ error: "Branch not found" });
      const { name, description, headShepherdId, headShepherdPhone } = req.body;
      if (name) branch.name = name;
      if (description) branch.description = description;
      if (headShepherdId || headShepherdPhone) {
        // Support both ID-based and phone-based lookup
        let shepherd = null;
        if (headShepherdId) {
          shepherd = await User.findById(headShepherdId).catch(() => null);
          if (!shepherd) {
            const m = await Member.findById(headShepherdId).catch(() => null);
            if (m)
              shepherd = await User.findOne({ phoneNumber: m.phoneNumber });
          }
        }
        if (!shepherd && headShepherdPhone) {
          shepherd = await User.findOne({ phoneNumber: headShepherdPhone });
          // Also try Member lookup to get the User
          if (!shepherd) {
            const m = await Member.findOne({ phoneNumber: headShepherdPhone });
            if (m)
              shepherd = await User.findOne({ phoneNumber: m.phoneNumber });
          }
        }
        if (shepherd) {
          branch.headShepherd = shepherd._id;
          branch.headShepherdName = shepherd.fullName;
          branch.headShepherdPhone = shepherd.phoneNumber;

          // Update User record with Branch Head Shepherd role
          await User.findByIdAndUpdate(shepherd._id, {
            role: "Branch Head Shepherd",
            branch: branch.name,
            isBranchShepherd: true,
          });

          // Also update Member record for consistency
          await Member.findOneAndUpdate(
            { phoneNumber: shepherd.phoneNumber },
            {
              role: "Branch Head Shepherd",
              branch: branch.name,
              isBranchShepherd: true,
            },
            { runValidators: false },
          );

          console.log(
            `✅ Assigned ${shepherd.fullName} as Branch Head Shepherd of ${branch.name}`,
          );
        }
      }
      const savedBranch = await branch.save();
      res.json(savedBranch);
    } catch (error) {
      console.error("Branch update error:", error);
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.delete(
  "/api/branches/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const b = await Branch.findByIdAndDelete(req.params.id);
      if (!b) return res.status(404).json({ error: "Branch not found" });
      res.json({ message: "Branch deleted" });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== QR ROUTES ==========
app.post("/api/qr/generate", authMiddleware, async (req, res) => {
  try {
    const { type, group, date } = req.body;
    let { cbsLocation } = req.body;
    if (!type || !date)
      return res.status(400).json({ error: "type and date required" });

    const isElevated = LEADERSHIP_ROLES.includes(req.user.role);
    const isCBSLocLeader = req.user.isCBSLeader === true;
    if (!isElevated && !isCBSLocLeader) {
      return res.status(403).json({ error: "Access denied" });
    }
    if (!isElevated && isCBSLocLeader) {
      if (type !== "cbs") {
        return res.status(403).json({
          error:
            "CBS Location Leaders can only generate QR codes for CBS sessions",
        });
      }
      if (!req.user.assignedCBSLocation) {
        return res.status(403).json({
          error: "No CBS location assigned to your account",
        });
      }
      cbsLocation = req.user.assignedCBSLocation;
    }

    const sessionDate = new Date(date);
    const dateStr = sessionDate.toISOString().split("T")[0];
    const expiresAt = getQRExpiry(type, date);
    if (new Date() > expiresAt)
      return res.status(400).json({
        error: "Registration time has already closed for this session",
      });

    // Group Leader always generates for their own group only (never "all")
    // Head/Branch shepherds may pass null/empty = create per-group sessions for all
    let preferredGroup = null;
    if (req.user.role === "Group Leader" && !isCBSLocLeader) {
      preferredGroup = req.user.group;
    } else if (group && group !== "all" && group !== "All" && group !== "") {
      preferredGroup = group;
    }

    // Create / reuse per-group QR sessions (fellowship & evangelism) or
    // location session (CBS). Every group gets its own token so group leaders
    // only ever see and print their own group's QR code.
    // Always pass YYYY-MM-DD so every group gets a session for the same day
    const session = await ensurePerGroupQRSessions({
      type,
      date: dateStr,
      cbsLocation: type === "cbs" ? cbsLocation : null,
      createdBy: req.user._id,
      createdByName: req.user.fullName,
      branch: req.user.branch || "MOR Head Quarter",
      preferredGroup,
    });

    if (!session) {
      return res.status(400).json({
        error: "Could not create QR session (expired or no groups)",
      });
    }

    // Seed Attendance documents so the date appears in manual dropdowns
    // for every group (fellowship/evangelism) or every CBS location.
    if (SHARED_SESSION_TYPES.includes(type) || type === "cbs") {
      await ensureAttendanceDateFromQR(
        type,
        dateStr,
        req.user._id,
        req.user.fullName,
      );
    }

    // Count how many group sessions exist for this type+date (for response)
    let groupSessionCount = 1;
    if (type !== "cbs") {
      const dayStart = new Date(dateStr + "T00:00:00.000Z");
      const dayEnd = new Date(dateStr + "T23:59:59.999Z");
      groupSessionCount = await QRSession.countDocuments({
        type,
        group: { $ne: null },
        date: { $gte: dayStart, $lte: dayEnd },
      });
    }

    const qrUrl = `${process.env.FRONTEND_URL || "https://mor-fellowship.vercel.app"}/qr-scan?token=${session.token}`;
    // Detect reuse: session already existed before this call (createdAt older than ~2s)
    const reused =
      session.createdAt &&
      Date.now() - new Date(session.createdAt).getTime() > 3000;

    res.status(reused ? 200 : 201).json({
      token: session.token,
      qrUrl,
      session,
      reused: !!reused,
      groupSessionCount,
    });
  } catch (error) {
    console.error("QR generate error:", error);
    res.status(500).json({ error: "Server error" });
  }
});

app.get("/api/qr/session/:token", async (req, res) => {
  try {
    const session = await QRSession.findOne({ token: req.params.token });
    if (!session) return res.status(404).json({ error: "Invalid QR code" });
    const now = new Date();
    if (now > session.expiresAt)
      return res.status(410).json({
        error: "QR session expired — registration is closed",
        expired: true,
      });
    res.json({
      session: {
        type: session.type,
        group: session.group,
        cbsLocation: session.cbsLocation,
        date: session.date,
        expiresAt: session.expiresAt,
        branch: session.branch,
      },
    });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.post("/api/qr/scan/:token", authMiddleware, async (req, res) => {
  try {
    const session = await QRSession.findOne({
      token: req.params.token,
      isActive: true,
    });
    if (!session)
      return res.status(404).json({ error: "Invalid or inactive QR code" });
    const now = new Date();
    if (now > session.expiresAt)
      return res.status(410).json({
        error: "Attendance registration is now closed for this session",
        expired: true,
      });

    // Resolve the scanning member
    const member = await Member.findOne({ phoneNumber: req.user.phoneNumber });
    if (!member)
      return res
        .status(404)
        .json({ error: "Member record not found for your account" });

    // Already scanned guard
    const alreadyScanned = session.scans.find(
      (s) => s.memberId?.toString() === member._id.toString(),
    );
    if (alreadyScanned)
      return res.status(409).json({
        error: "You have already scanned for this session",
        alreadyScanned: true,
        memberName: member.fullName,
        group: member.group,
        membershipStatus: member.membershipStatus,
        phoneNumber: member.phoneNumber,
        timing: alreadyScanned.timing,
        scanTime: alreadyScanned.scanTime,
      });

    const timing = isOnTime(session.type, now) ? "on_time" : "late";

    // Add scan to QRSession — include member's branch so Branch Head Shepherd can filter
    session.scans.push({
      memberId: member._id,
      memberName: member.fullName,
      group: member.group,
      branch: member.branch || req.user.branch || "MOR Head Quarter",
      membershipStatus: member.membershipStatus,
      scanTime: now,
      timing,
    });
    await session.save();

    // ─── Write into the Attendance register ──────────────────────────────
    const dateStr = session.date.toISOString().split("T")[0];

    if (session.type === "cbs") {
      // CBS is ALWAYS location-based: record present where they scanned.
      // Do not write presence into the member's home location or ministry group.
      const loc = session.cbsLocation || member.cbsLocation || null;
      if (loc) {
        try {
          await recordCBSPresentAtLocation({
            member,
            cbsLocation: loc,
            date: session.date,
            checkInTime: now,
            scanMethod: "qr",
            recordedBy: req.user._id,
            recordedByName: req.user.fullName,
            branch: member.branch || session.branch || req.user.branch,
          });
          // Also mirror into the member's ministry group so group leaders /
          // head shepherds track CBS attendance under the member's group.
          try {
            await mirrorCBSToMinistryGroups({
              date: session.date,
              records: [
                {
                  memberId: member._id,
                  memberName: member.fullName,
                  status: "present",
                  checkInTime: now,
                  scanMethod: "qr",
                },
              ],
              cbsLocation: loc,
              recordedBy: req.user._id,
              recordedByName: req.user.fullName,
              branch: member.branch || session.branch || req.user.branch,
            });
          } catch (mirrorErr) {
            console.error("CBS mirror after QR scan:", mirrorErr.message);
          }
          // Background: shared CBS seed + QR (scan response must stay fast)
          const bgScan = {
            date: session.date,
            loc,
            userId: req.user._id,
            userName: req.user.fullName,
            branch: session.branch || req.user.branch || "MOR Head Quarter",
          };
          setImmediate(() => {
            (async () => {
              try {
                await propagateSharedCBS({
                  type: "cbs",
                  date: bgScan.date,
                  cbsLocation: bgScan.loc,
                  recordedBy: bgScan.userId,
                  recordedByName: bgScan.userName,
                });
              } catch (e) {
                console.error("propagateSharedCBS after QR:", e.message);
              }
              try {
                await ensurePerGroupQRSessions({
                  type: "cbs",
                  date: bgScan.date,
                  cbsLocation: bgScan.loc,
                  createdBy: bgScan.userId,
                  createdByName: bgScan.userName,
                  branch: bgScan.branch,
                });
              } catch (e) {
                console.error("ensurePerGroupQR after QR:", e.message);
              }
            })().catch((e) => console.error("QR scan bg:", e.message));
          });
        } catch (e) {
          console.error("CBS location record on QR scan:", e.message);
        }
      }
    } else {
      // Fellowship / evangelism — group register
      const effectiveGroup = session.group || member.group;
      const attQuery = {
        type: session.type,
        group: effectiveGroup,
        date: {
          $gte: new Date(dateStr + "T00:00:00.000Z"),
          $lt: new Date(dateStr + "T23:59:59.999Z"),
        },
      };
      let attendance = await Attendance.findOne(attQuery);
      if (!attendance) {
        const groupMembers = effectiveGroup
          ? await Member.find({ group: effectiveGroup }).select("_id fullName")
          : [];
        const initialRecords = groupMembers.map((m) => ({
          memberId: m._id,
          memberName: m.fullName,
          status: "absent",
          checkInTime: null,
          scanMethod: "manual",
        }));
        attendance = new Attendance({
          type: session.type,
          group: effectiveGroup,
          branch: member.branch || req.user.branch,
          date: new Date(dateStr + "T00:00:00.000Z"),
          records: initialRecords,
          stats: {
            total: initialRecords.length,
            present: 0,
            absent: initialRecords.length,
            percentage: 0,
          },
          recordedBy: req.user._id,
          recordedByName: req.user.fullName,
        });
      }
      const er = attendance.records.find(
        (r) =>
          (r.memberId && r.memberId.toString() === member._id.toString()) ||
          r.memberName === member.fullName,
      );
      if (er) {
        er.status = "present";
        er.checkInTime = now;
        er.scanMethod = "qr";
      } else {
        attendance.records.push({
          memberId: member._id,
          memberName: member.fullName,
          status: "present",
          checkInTime: now,
          scanMethod: "qr",
        });
      }
      const total = attendance.records.length;
      const present = attendance.records.filter(
        (r) => r.status === "present",
      ).length;
      attendance.stats = {
        total,
        present,
        absent: total - present,
        percentage: total > 0 ? Math.round((present / total) * 100) : 0,
      };
      await attendance.save();
      // Background post-scan shared/QR work
      const bgFe = {
        attendance,
        type: session.type,
        date: session.date,
        userId: req.user._id,
        userName: req.user.fullName,
        branch: session.branch || req.user.branch || "MOR Head Quarter",
        group: effectiveGroup,
      };
      setImmediate(() => {
        (async () => {
          try {
            await propagateSharedSessionToAllGroups(bgFe.attendance);
            await ensurePerGroupQRSessions({
              type: bgFe.type,
              date: bgFe.date,
              createdBy: bgFe.userId,
              createdByName: bgFe.userName,
              branch: bgFe.branch,
              preferredGroup: bgFe.group,
            });
            await syncAttendanceToQRScans(bgFe.attendance);
          } catch (e) {
            console.error("post-scan group attendance:", e.message);
          }
        })().catch((e) => console.error("FE scan bg:", e.message));
      });
    }

    await logActivity(
      `scanned QR attendance (${session.type}) — ${timing === "on_time" ? "on time" : "late"}`,
      req.user,
    );

    res.json({
      message: `Attendance recorded! You are ${timing === "on_time" ? "On Time" : "Late"}`,
      timing,
      memberName: member.fullName,
      // effectiveGroup only exists inside the fellowship/evangelism branch above;
      // this is the same value (session group, else the member's) usable everywhere.
      group: member.group || session.group || null,
      membershipStatus: member.membershipStatus,
      phoneNumber: member.phoneNumber,
      scanTime: now,
      sessionType: session.type,
      sessionDate: session.date,
      cbsLocation: session.cbsLocation || null,
    });
  } catch (error) {
    console.error("QR scan error:", error);
    res.status(500).json({ error: "Server error" });
  }
});

app.get("/api/qr/sessions", authMiddleware, async (req, res) => {
  try {
    let query = {};
    const isGroupLeader = req.user.role === "Group Leader" && req.user.group;
    const isCBSLocLeader =
      req.user.isCBSLeader === true && !!req.user.assignedCBSLocation;

    if (req.user.role === "Head Shepherd") {
      query = { branch: "MOR Head Quarter" };
    } else if (req.user.role === "Branch Head Shepherd") {
      if (req.user.branch) {
        query = {
          $or: [{ branch: req.user.branch }, { createdBy: req.user._id }],
        };
      } else {
        query.createdBy = req.user._id;
      }
    } else if (isGroupLeader || isCBSLocLeader) {
      // Group leaders (including those who are also CBS location leaders)
      // must see THEIR GROUP's fellowship/evangelism QR sessions.
      //
      // PERF: heal shared QR sessions in the background (throttled ~90s).
      // Listing must stay fast for all roles.
      if (isGroupLeader) {
        const glUser = req.user;
        scheduleQRSessionsHeal(`gl:${glUser.group}`, async () => {
          const since = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000);
          const recentOther = await QRSession.find({
            type: { $in: ["fellowship", "evangelism"] },
            group: { $ne: null, $exists: true },
            date: { $gte: since },
          })
            .select("type date")
            .sort({ date: -1 })
            .limit(30)
            .lean();
          const seen = new Set();
          for (const s of recentOther) {
            const day = new Date(s.date).toISOString().slice(0, 10);
            const key = `${s.type}|${day}`;
            if (seen.has(key)) continue;
            seen.add(key);
            await ensurePerGroupQRSessions({
              type: s.type,
              date: day,
              createdBy: glUser._id,
              createdByName: glUser.fullName,
              branch: glUser.branch || "MOR Head Quarter",
              preferredGroup: glUser.group,
            });
          }
          const attDays = await Attendance.aggregate([
            {
              $match: {
                type: { $in: ["fellowship", "evangelism"] },
                group: { $ne: null },
                date: { $gte: since },
              },
            },
            {
              $group: {
                _id: {
                  type: "$type",
                  day: {
                    $dateToString: {
                      format: "%Y-%m-%d",
                      date: "$date",
                      timezone: "UTC",
                    },
                  },
                },
              },
            },
            { $limit: 30 },
          ]);
          for (const d of attDays) {
            const key = `${d._id.type}|${d._id.day}`;
            if (seen.has(key)) continue;
            seen.add(key);
            await ensurePerGroupQRSessions({
              type: d._id.type,
              date: d._id.day,
              createdBy: glUser._id,
              createdByName: glUser.fullName,
              branch: glUser.branch || "MOR Head Quarter",
              preferredGroup: glUser.group,
            });
          }
          if (glUser.isCBSLeader && glUser.assignedCBSLocation) {
            const cbsDays = await Attendance.aggregate([
              { $match: { type: "cbs", date: { $gte: since } } },
              {
                $group: {
                  _id: {
                    $dateToString: {
                      format: "%Y-%m-%d",
                      date: "$date",
                      timezone: "UTC",
                    },
                  },
                },
              },
              { $limit: 20 },
            ]);
            for (const d of cbsDays) {
              await ensurePerGroupQRSessions({
                type: "cbs",
                date: d._id,
                cbsLocation: glUser.assignedCBSLocation,
                createdBy: glUser._id,
                createdByName: glUser.fullName,
                branch: glUser.branch || "MOR Head Quarter",
                preferredGroup: glUser.group,
              });
            }
          }
        });
      } else if (isCBSLocLeader) {
        const cbsUser = req.user;
        scheduleQRSessionsHeal(
          `cbs:${cbsUser.assignedCBSLocation}`,
          async () => {
            const since = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000);
            const cbsRecent = await QRSession.find({
              type: "cbs",
              date: { $gte: since },
            })
              .select("date")
              .limit(20)
              .lean();
            const days = new Set(
              cbsRecent.map((s) => new Date(s.date).toISOString().slice(0, 10)),
            );
            const attDays = await Attendance.aggregate([
              { $match: { type: "cbs", date: { $gte: since } } },
              {
                $group: {
                  _id: {
                    $dateToString: {
                      format: "%Y-%m-%d",
                      date: "$date",
                      timezone: "UTC",
                    },
                  },
                },
              },
              { $limit: 20 },
            ]);
            attDays.forEach((d) => days.add(d._id));
            for (const day of days) {
              await ensurePerGroupQRSessions({
                type: "cbs",
                date: day,
                cbsLocation: cbsUser.assignedCBSLocation,
                createdBy: cbsUser._id,
                createdByName: cbsUser.fullName,
                branch: cbsUser.branch || "MOR Head Quarter",
              });
            }
          },
        );
      }

      // Build query: own group sessions + own CBS location + own created
      const orClauses = [];
      if (isGroupLeader) {
        orClauses.push({ group: req.user.group });
      }
      if (isCBSLocLeader) {
        orClauses.push({
          type: "cbs",
          cbsLocation: req.user.assignedCBSLocation,
        });
      }
      orClauses.push({ createdBy: req.user._id });
      query = { $or: orClauses };
    } else {
      // Fallback: only sessions this user created
      query = { createdBy: req.user._id };
    }

    const sessions = await QRSession.find(query)
      .select("-__v")
      .sort({ createdAt: -1 })
      .limit(80)
      .lean();
    res.set("Cache-Control", "private, max-age=8");
    res.json(sessions);
  } catch (error) {
    console.error("GET /api/qr/sessions:", error);
    res.status(500).json({ error: "Server error" });
  }
});

app.get("/api/qr/sessions/:id", authMiddleware, async (req, res) => {
  try {
    const session = await QRSession.findById(req.params.id);
    if (!session) return res.status(404).json({ error: "Session not found" });
    // Head Shepherd may only view HQ sessions
    if (
      req.user.role === "Head Shepherd" &&
      session.branch !== "MOR Head Quarter"
    ) {
      return res.status(403).json({ error: "Access denied" });
    }
    // Group leaders may only view their own group's session
    if (
      req.user.role === "Group Leader" &&
      session.group &&
      session.group !== req.user.group
    ) {
      return res
        .status(403)
        .json({ error: "Access denied — not your group QR" });
    }

    const out = session.toObject();
    const dateStr = new Date(session.date).toISOString().split("T")[0];
    const dayStart = new Date(dateStr + "T00:00:00.000Z");
    const dayEnd = new Date(dateStr + "T23:59:59.999Z");

    // Scope to the viewer's group when they are a group leader
    const viewGroup =
      req.user.role === "Group Leader" ? req.user.group : session.group || null;

    if (viewGroup) {
      out.scans = (out.scans || []).filter((s) => s.group === viewGroup);
    }

    // ── Merge physical (manual) attendance into scans so View QR shows
    // both QR scans and members marked present on the attendance register.
    const attQuery = {
      type: session.type,
      date: { $gte: dayStart, $lt: dayEnd },
    };
    if (session.type === "cbs" && session.cbsLocation) {
      attQuery.cbsLocation = session.cbsLocation;
      if (viewGroup) attQuery.group = viewGroup; // group-mirrored CBS if any
    } else if (viewGroup) {
      attQuery.group = viewGroup;
    }

    let attDocs = [];
    if (viewGroup || session.type === "cbs") {
      const one = await Attendance.findOne(attQuery).lean();
      if (one) attDocs = [one];
      // CBS location register may be group=null — also load that
      if (session.type === "cbs" && session.cbsLocation) {
        const locAtt = await Attendance.findOne({
          type: "cbs",
          cbsLocation: session.cbsLocation,
          group: null,
          date: { $gte: dayStart, $lt: dayEnd },
        }).lean();
        if (locAtt) attDocs.push(locAtt);
      }
    } else {
      // Shepherd viewing a group-scoped session without viewGroup, or null-group:
      // load all attendance for this type+date
      attDocs = await Attendance.find({
        type: session.type,
        date: { $gte: dayStart, $lt: dayEnd },
        ...(session.group ? { group: session.group } : {}),
      }).lean();
    }

    const scanKey = (name, id) =>
      (id ? id.toString() : "") + "|" + (name || "");
    const existingKeys = new Set(
      (out.scans || []).map((s) => scanKey(s.memberName, s.memberId)),
    );

    for (const att of attDocs) {
      for (const r of att.records || []) {
        if (r.status !== "present") continue;
        const key = scanKey(r.memberName, r.memberId);
        if (existingKeys.has(key)) continue;
        // Skip if name already present under another key
        if ((out.scans || []).some((s) => s.memberName === r.memberName))
          continue;

        const checkIn = r.checkInTime ? new Date(r.checkInTime) : null;
        let timing = "on_time";
        if (r.scanMethod === "qr" && checkIn) {
          timing = isOnTime(session.type, checkIn) ? "on_time" : "late";
        }
        out.scans = out.scans || [];
        out.scans.push({
          memberId: r.memberId || null,
          memberName: r.memberName,
          group: att.group || viewGroup || session.group || null,
          branch: att.branch || session.branch || null,
          membershipStatus: null,
          scanTime: checkIn || session.date,
          timing,
          fromManual: r.scanMethod !== "qr",
        });
        existingKeys.add(key);
      }
    }

    // Build groupSummary from attendance (preferred) or from merged scans
    if (viewGroup) {
      const att =
        attDocs.find((a) => a.group === viewGroup) || attDocs[0] || null;
      if (att) {
        const present = (att.records || []).filter(
          (r) => r.status === "present",
        );
        const absent = (att.records || []).filter((r) => r.status === "absent");
        const lateScans = (out.scans || []).filter((s) => s.timing === "late");
        out.groupSummary = {
          group: viewGroup,
          total: att.stats?.total ?? (att.records || []).length,
          present: att.stats?.present ?? present.length,
          absent: att.stats?.absent ?? absent.length,
          late: lateScans.length,
          onTime: Math.max(
            0,
            (att.stats?.present ?? present.length) - lateScans.length,
          ),
          percentage: att.stats?.percentage ?? 0,
          records: att.records || [],
        };
      } else {
        const lateScans = (out.scans || []).filter((s) => s.timing === "late");
        out.groupSummary = {
          group: viewGroup,
          total: out.scans.length,
          present: out.scans.length,
          absent: 0,
          late: lateScans.length,
          onTime: out.scans.length - lateScans.length,
          percentage: 0,
          records: [],
        };
      }
    }

    res.json(out);
  } catch (error) {
    console.error("GET qr/sessions/:id", error);
    res.status(500).json({ error: "Server error" });
  }
});

// ========== FOLLOW-UP ASSIGNMENTS ==========
app.get("/api/assignments", authMiddleware, async (req, res) => {
  try {
    let query = {};
    if (req.user.role === "Group Leader") query.group = req.user.group;
    else if (req.user.role === "Branch Head Shepherd")
      query.branch = req.user.branch;
    else if (
      MEMBER_LEVEL_ROLES.includes(req.user.role) &&
      !req.query.assignedTo
    ) {
      // Ordinary member viewing their own follow-up leader.
      // Skip when ?assignedTo is passed — that means a steward/leader with Member role
      // is fetching their own assigned members; the block below handles it.
      const memberRecord = await Member.findOne({
        phoneNumber: req.user.phoneNumber,
      });
      const ids = [req.user._id];
      if (
        memberRecord &&
        memberRecord._id.toString() !== req.user._id.toString()
      ) {
        ids.push(memberRecord._id);
      }
      query.member = { $in: ids };
    }
    // Explicit query overrides from request (for steward/leader fetching their assigned members)
    if (req.query.assignedTo) {
      // When a steward/leader queries their own assignments, resolve both User and Member IDs
      const reqId = req.query.assignedTo;
      const memberRecord = await Member.findById(reqId).catch(() => null);
      const userRecord = await User.findById(reqId).catch(() => null);
      const ids = [reqId];
      if (memberRecord) {
        // Also find the User record for this member
        const linkedUser = await User.findOne({
          phoneNumber: memberRecord.phoneNumber,
        }).catch(() => null);
        if (linkedUser) ids.push(linkedUser._id.toString());
      }
      if (userRecord) {
        // Also find the Member record for this user
        const linkedMember = await Member.findOne({
          phoneNumber: userRecord.phoneNumber,
        }).catch(() => null);
        if (linkedMember) ids.push(linkedMember._id.toString());
      }
      query.assignedTo = { $in: [...new Set(ids)] };
    }
    if (req.query.group) query.group = req.query.group;
    const assignments = await Assignment.find(query).sort({ createdAt: -1 });
    res.json(assignments);
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.post(
  "/api/assignments",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const { assignedToId, memberId, notes } = req.body;
      if (!assignedToId || !memberId)
        return res
          .status(400)
          .json({ error: "assignedToId and memberId required" });

      // Look up leader/steward: try Member first (dropdown sends Member._id),
      // then fall back to User for cases where IDs align
      let assignedToMember = await Member.findById(assignedToId).catch(
        () => null,
      );
      let assignedToUser = await User.findById(assignedToId).catch(() => null);

      // If found as Member but not User, look up User by phone for the _id reference
      if (assignedToMember && !assignedToUser) {
        assignedToUser = await User.findOne({
          phoneNumber: assignedToMember.phoneNumber,
        }).catch(() => null);
      }
      if (!assignedToMember && !assignedToUser)
        return res.status(404).json({ error: "Leader/Steward not found" });

      // Use whichever record we have for name/role
      const assignedToName =
        assignedToMember?.fullName || assignedToUser?.fullName || "Unknown";
      const assignedToRole =
        assignedToMember?.membershipStatus === "Leader" ? "Leader" : "Steward";
      const assignedToStatus = assignedToMember?.membershipStatus || "";
      // Use the User _id if available (for DB ref), else use the Member _id
      const assignedToRef = assignedToUser?._id || assignedToMember?._id;

      const member = await Member.findById(memberId);
      if (!member) return res.status(404).json({ error: "Member not found" });
      if (req.user.role === "Group Leader" && member.group !== req.user.group)
        return res
          .status(403)
          .json({ error: "You can only assign members in your own group" });
      const existing = await Assignment.findOne({
        assignedTo: assignedToRef,
        member: memberId,
      });
      if (existing)
        return res
          .status(409)
          .json({ error: "This member is already assigned to this person" });
      const assignment = new Assignment({
        assignedBy: req.user._id,
        assignedByName: req.user.fullName,
        assignedTo: assignedToRef,
        assignedToName,
        assignedToRole,
        assignedToStatus,
        member: member._id,
        memberName: member.fullName,
        memberPhone: member.phoneNumber,
        memberStatus: member.membershipStatus,
        group: member.group,
        branch: member.branch || "MOR Head Quarter",
        notes: notes || "",
      });
      await assignment.save();
      await Member.findByIdAndUpdate(memberId, {
        assignedTo: assignedToRef,
        assignedToName,
      });
      await logActivity(
        `assigned ${member.fullName} to ${assignedToName} for follow-up`,
        req.user,
      );
      res.status(201).json(assignment);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

app.delete(
  "/api/assignments/:id",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "Group Leader",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const assignment = await Assignment.findById(req.params.id);
      if (!assignment)
        return res.status(404).json({ error: "Assignment not found" });
      await Member.findByIdAndUpdate(assignment.member, {
        assignedTo: null,
        assignedToName: null,
      });
      await Assignment.findByIdAndDelete(req.params.id);
      res.json({ message: "Assignment removed" });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== REPORTS ==========
app.get("/api/reports", authMiddleware, async (req, res) => {
  try {
    let query = {};
    if (req.user.role === "Group Leader") query.targetGroup = req.user.group;
    else if (req.user.role === "Branch Head Shepherd" && req.user.branch) {
      // Show reports targeted at this branch OR general system reports
      query = {
        $or: [{ targetBranch: req.user.branch }, { scope: "general" }],
      };
    }
    const reports = await Report.find(query).sort({ createdAt: -1 }).limit(100);
    res.json(reports);
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.post("/api/reports", authMiddleware, async (req, res) => {
  try {
    const { title, body, type, targetGroup, targetBranch } = req.body;
    const scope = targetGroup ? "group" : targetBranch ? "branch" : "general";
    const sentToUsers = await User.find(
      { role: { $in: ["Head Shepherd", "System Admin"] } },
      { _id: 1, fullName: 1, role: 1 },
    );
    const report = new Report({
      title,
      body,
      type: type || "manual",
      scope,
      targetGroup,
      targetBranch,
      sentBy: req.user._id,
      sentByName: req.user.fullName,
      sentTo: sentToUsers.map((u) => ({
        userId: u._id,
        name: u.fullName,
        role: u.role,
      })),
      period: {
        start: new Date(new Date().getFullYear(), 0, 1),
        end: new Date(),
      },
    });
    await report.save();
    // Reports without a group/branch target are for Head Shepherds only
    // (personal to each HS). Group-scoped reports keep type "report" + targetGroup.
    const hsRecipients = await User.find(
      {
        role: { $in: ["Head Shepherd", "System Admin"] },
        approvalStatus: { $ne: "pending" },
      },
      { _id: 1 },
    ).lean();
    await Promise.all(
      hsRecipients.map((hs) =>
        sendSystemNotification(
          `📋 New Report: ${title}`,
          `${req.user.fullName} submitted a report: ${title}`,
          "personal",
          null,
          hs._id,
        ),
      ),
    );
    res.status(201).json(report);
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.put("/api/reports/:id/read", authMiddleware, async (req, res) => {
  try {
    await Report.findByIdAndUpdate(req.params.id, {
      $addToSet: { readBy: req.user._id },
    });
    res.json({ message: "Marked as read" });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== NOTIFICATION SCHEDULES / REMINDERS ==========
function normalizeReminderData(body, user) {
  const days = Array.isArray(body.daysOfWeek)
    ? body.daysOfWeek
        .map(Number)
        .filter((d) => Number.isInteger(d) && d >= 0 && d <= 6)
    : [];
  const times = Array.isArray(body.times)
    ? [
        ...new Set(
          body.times
            .map(String)
            .filter((t) => /^([01]\d|2[0-3]):[0-5]\d$/.test(t)),
        ),
      ].sort()
    : [];
  const data = {
    title: String(body.title || "").trim(),
    message: String(body.message || "").trim(),
    activityType: body.activityType || "general",
    daysOfWeek: [...new Set(days)].sort((a, b) => a - b),
    times,
    isActive: body.isActive !== false,
    targetScope: body.targetScope || "all",
    targetGroup: body.targetGroup || undefined,
    targetBranch: body.targetBranch || undefined,
  };
  if (user.role === "Group Leader") {
    data.targetScope = "group";
    data.targetGroup = user.group || undefined;
    data.targetBranch = user.branch || undefined;
  } else if (user.role === "Branch Head Shepherd") {
    data.targetScope = "branch";
    data.targetBranch = user.branch || undefined;
    data.targetGroup = undefined;
  }
  if (
    !data.title ||
    !data.message ||
    !data.daysOfWeek.length ||
    !data.times.length
  ) {
    throw Object.assign(
      new Error(
        "Title, message, at least one day, and at least one time are required",
      ),
      { statusCode: 400 },
    );
  }
  if (data.times.length > 12)
    throw Object.assign(
      new Error("You can set up to 12 reminder times per day"),
      { statusCode: 400 },
    );
  return data;
}

function reminderInUserScope(reminder, user) {
  if (["Head Shepherd", "System Admin"].includes(user.role)) return true;
  if (user.role === "Branch Head Shepherd")
    return (
      reminder.targetBranch === user.branch ||
      reminder.createdBy?.toString() === user._id.toString()
    );
  if (user.role === "Group Leader")
    return (
      reminder.targetGroup === user.group ||
      reminder.createdBy?.toString() === user._id.toString()
    );
  return false;
}

app.get("/api/notification-schedules", authMiddleware, async (req, res) => {
  try {
    let query = {};
    if (req.user.role === "Branch Head Shepherd")
      query = {
        $or: [{ targetBranch: req.user.branch }, { createdBy: req.user._id }],
      };
    else if (req.user.role === "Group Leader")
      query = {
        $or: [{ targetGroup: req.user.group }, { createdBy: req.user._id }],
      };
    else if (!["Head Shepherd", "System Admin"].includes(req.user.role))
      return res.status(403).json({ error: "Access denied" });
    res.json(await NotifSchedule.find(query).sort({ createdAt: -1 }).lean());
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

app.post(
  "/api/notification-schedules",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "Group Leader"),
  async (req, res) => {
    try {
      const schedData = normalizeReminderData(req.body, req.user);
      const s = await NotifSchedule.create({
        ...schedData,
        createdBy: req.user._id,
      });
      res.status(201).json(s);
    } catch (error) {
      res
        .status(error.statusCode || 500)
        .json({ error: error.message || "Server error" });
    }
  },
);

app.put(
  "/api/notification-schedules/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "Group Leader"),
  async (req, res) => {
    try {
      const s = await NotifSchedule.findById(req.params.id);
      if (!s) return res.status(404).json({ error: "Reminder not found" });
      if (!reminderInUserScope(s, req.user))
        return res.status(403).json({ error: "Access denied" });
      const data = normalizeReminderData(
        { ...s.toObject(), ...req.body },
        req.user,
      );
      const updated = await NotifSchedule.findByIdAndUpdate(s._id, data, {
        new: true,
        runValidators: true,
      });
      res.json(updated);
    } catch (error) {
      res
        .status(error.statusCode || 500)
        .json({ error: error.message || "Server error" });
    }
  },
);

app.delete(
  "/api/notification-schedules/:id",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "Group Leader"),
  async (req, res) => {
    try {
      const s = await NotifSchedule.findById(req.params.id);
      if (!s) return res.status(404).json({ error: "Reminder not found" });
      if (!reminderInUserScope(s, req.user))
        return res.status(403).json({ error: "Access denied" });
      await NotifSchedule.findByIdAndDelete(s._id);
      res.json({ message: "Reminder deleted" });
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// ========== NOTIFICATIONS ==========
app.get("/api/push/public-key", authMiddleware, (req, res) => {
  if (!getPushService().configured)
    return res
      .status(503)
      .json({ error: "Device notifications have not been configured yet" });
  res.json({ publicKey: getPushService().publicKey });
});

// Save / refresh this device's subscription. Idempotent; an endpoint always
// belongs to the most recent user who registered it (shared devices).
app.post("/api/push/subscribe", authMiddleware, async (req, res) => {
  try {
    const subscription = req.body;
    if (
      !subscription?.endpoint ||
      !subscription?.keys?.p256dh ||
      !subscription?.keys?.auth
    )
      return res
        .status(400)
        .json({ error: "Invalid device notification subscription" });
    await PushSubscription.findOneAndUpdate(
      { endpoint: subscription.endpoint },
      {
        $set: {
          user: req.user._id,
          endpoint: subscription.endpoint,
          keys: subscription.keys,
          userAgent: String(req.headers["user-agent"] || "").slice(0, 300),
          failCount: 0,
          lastError: null,
          updatedAt: new Date(),
        },
      },
      { upsert: true, new: true, setDefaultsOnInsert: true },
    );
    res.status(201).json({ message: "This device is ready for notifications" });
  } catch (error) {
    res.status(500).json({ error: "Could not save this device" });
  }
});

// Called by the SERVICE WORKER when the browser rotates/expires a subscription
// ("pushsubscriptionchange"). There is no login token in a service worker, so
// the device proves itself with its previous endpoint (an unguessable URL).
app.post("/api/push/resubscribe", async (req, res) => {
  try {
    const { oldEndpoint, subscription } = req.body || {};
    if (
      !oldEndpoint ||
      !subscription?.endpoint ||
      !subscription?.keys?.p256dh ||
      !subscription?.keys?.auth
    )
      return res.status(400).json({ error: "Invalid subscription" });
    const old = await PushSubscription.findOne({ endpoint: oldEndpoint });
    if (!old) return res.status(404).json({ error: "Unknown device" });
    await PushSubscription.deleteOne({ _id: old._id });
    await PushSubscription.findOneAndUpdate(
      { endpoint: subscription.endpoint },
      {
        $set: {
          user: old.user,
          endpoint: subscription.endpoint,
          keys: subscription.keys,
          userAgent: old.userAgent,
          failCount: 0,
          lastError: null,
          updatedAt: new Date(),
        },
      },
      { upsert: true, new: true, setDefaultsOnInsert: true },
    );
    res.json({ message: "Device re-registered" });
  } catch (error) {
    res.status(500).json({ error: "Could not re-register this device" });
  }
});

// Called on logout so a shared / handed-over device stops receiving the
// previous user's notifications.
app.post("/api/push/unsubscribe", authMiddleware, async (req, res) => {
  try {
    const endpoint = req.body && req.body.endpoint;
    if (endpoint)
      await PushSubscription.deleteOne({ endpoint, user: req.user._id });
    else await PushSubscription.deleteMany({ user: req.user._id });
    res.json({ message: "This device will no longer receive notifications" });
  } catch (error) {
    res.status(500).json({ error: "Could not remove this device" });
  }
});

// Is push set up on the server, and how many devices does this user have?
app.get("/api/push/status", authMiddleware, async (req, res) => {
  try {
    const devices = await PushSubscription.find({ user: req.user._id })
      .select(
        "endpoint userAgent lastSuccessAt lastFailureAt lastError failCount updatedAt",
      )
      .lean();
    res.json({
      configured: getPushService().configured,
      devices: devices.map((d) => ({
        host: (() => {
          try {
            return new URL(d.endpoint).host;
          } catch (_) {
            return "unknown";
          }
        })(),
        userAgent: d.userAgent,
        lastSuccessAt: d.lastSuccessAt,
        lastFailureAt: d.lastFailureAt,
        lastError: d.lastError,
        failCount: d.failCount,
        registeredAt: d.updatedAt,
      })),
    });
  } catch (error) {
    res.status(500).json({ error: "Could not read push status" });
  }
});

// Send a real push to all of the caller's devices and report per-device results.
app.post("/api/push/test", authMiddleware, async (req, res) => {
  try {
    const result = await getPushService().sendTestToUser(req.user);
    if (!result.configured)
      return res.status(503).json({
        error:
          "Push is not configured on the server (VAPID environment variables missing).",
      });
    if (!result.devices.length)
      return res.status(404).json({
        error:
          "No device is registered for your account yet. Open the app on your phone, allow notifications, then try again.",
      });
    res.json(result);
  } catch (error) {
    res.status(500).json({ error: "Could not send a test notification" });
  }
});

app.get("/api/notifications", authMiddleware, async (req, res) => {
  try {
    // Keep the role-scope rules in one place so the in-app list and push
    // delivery always agree about who may receive a notification.
    const candidates = await Notification.find({
      deletedBy: { $ne: req.user._id },
    })
      .sort({ createdAt: -1 })
      .limit(200)
      .lean();

    const notifications = candidates
      .filter((notification) => notificationIsForUser(notification, req.user))
      .slice(0, 50)
      .map((n) => ({
        ...n,
        isRead: (n.readBy || []).some(
          (id) => id?.toString() === req.user._id.toString(),
        ),
      }));

    res.json(notifications);
  } catch (error) {
    console.error("Notification list error:", error.message);
    res.status(500).json({ error: "Server error" });
  }
});

// Opening the app clears the device's notification count, but never deletes
// notifications; they remain visible in the Notifications page.
app.post("/api/notifications/read-all", authMiddleware, async (req, res) => {
  try {
    const unread = await Notification.find({ readBy: { $ne: req.user._id } })
      .select("_id type targetGroup targetBranch targetUser")
      .lean();
    const ids = unread
      .filter((notification) => notificationIsForUser(notification, req.user))
      .map((notification) => notification._id);
    if (ids.length)
      await Notification.updateMany(
        { _id: { $in: ids } },
        { $addToSet: { readBy: req.user._id } },
      );
    res.json({ message: "Notification counter cleared", count: ids.length });
  } catch (error) {
    res.status(500).json({ error: "Could not clear notification counter" });
  }
});

app.post(
  "/api/notifications",
  authMiddleware,
  roleMiddleware("Head Shepherd", "Branch Head Shepherd", "Group Leader"),
  async (req, res) => {
    try {
      // Only Head Shepherds, Branch Head Shepherds, and Group Leaders may
      // manually send notifications. Members cannot send notifications.
      if (req.user.role === "Group Leader") {
        req.body.type = "group";
        req.body.targetGroup = req.user.group;
        req.body.targetBranch = req.user.branch || req.body.targetBranch;
      } else if (req.user.role === "Branch Head Shepherd") {
        // Branch-scoped unless they explicitly mark general with no branch
        if (req.body.type !== "general") {
          req.body.targetBranch =
            req.body.targetBranch || req.user.branch || null;
        }
      }
      // Head Shepherd / System Admin: leave type & targets as provided
      // so "general" stays global when no targetBranch/targetGroup is set.
      const notification = new Notification({
        ...req.body,
        sentBy: req.user._id,
        sentByName: req.user.fullName,
        sentByRole: req.user.role,
      });
      await notification.save();
      await sendPushForNotification(notification);
      res.status(201).json(notification);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);
app.post("/api/notifications/:id/read", authMiddleware, async (req, res) => {
  try {
    const n = await Notification.findById(req.params.id);
    if (!n) return res.status(404).json({ error: "Notification not found" });
    if (!n.readBy.includes(req.user._id)) {
      n.readBy.push(req.user._id);
      await n.save();
    }
    res.json({ message: "Marked as read" });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});
// Clear is deliberately separate from individual deletion.
// Head Shepherd/System Admin: permanently clear the notification collection.
// Branch Shepherd: permanently clear only notifications belonging to their branch.
app.delete("/api/notifications/clear", authMiddleware, async (req, res) => {
  try {
    if (["Head Shepherd", "System Admin"].includes(req.user.role)) {
      const result = await Notification.deleteMany({});
      return res.json({
        message: "All notifications cleared",
        deleted: result.deletedCount || 0,
      });
    }

    if (req.user.role === "Branch Head Shepherd" && req.user.branch) {
      const branchGroups = await Group.find({ branch: req.user.branch })
        .select("name")
        .lean();
      const groupNames = branchGroups.map((g) => g.name);
      const result = await Notification.deleteMany({
        $or: [
          { targetBranch: req.user.branch },
          { targetGroup: { $in: groupNames } },
        ],
      });
      return res.json({
        message: "Branch notifications cleared",
        deleted: result.deletedCount || 0,
      });
    }

    return res
      .status(403)
      .json({ error: "You do not have permission to clear notifications" });
  } catch (error) {
    console.error("Clear notifications error:", error.message);
    res.status(500).json({ error: "Could not clear notifications" });
  }
});

app.delete("/api/notifications/:id", authMiddleware, async (req, res) => {
  try {
    const n = await Notification.findById(req.params.id);
    if (!n) return res.status(404).json({ error: "Notification not found" });
    if (!notificationIsForUser(n, req.user))
      return res
        .status(403)
        .json({ error: "You cannot delete this notification" });

    // Individual deletion is always personal. Even Head/Branch Shepherds do
    // not remove the shared record unless they explicitly use Clear.
    await Notification.updateOne(
      { _id: n._id },
      { $addToSet: { deletedBy: req.user._id } },
    );
    res.json({ message: "Notification deleted from your account" });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== MEDIA ROUTES ==========
app.get("/api/media", authMiddleware, async (req, res) => {
  try {
    let query = {};
    if (req.user.role === "Branch Head Shepherd" && req.user.branch) {
      query.branch = req.user.branch;
    }
    res.json(await Media.find(query).sort({ createdAt: -1 }));
  } catch (e) {
    res.status(500).json({ error: "Server error" });
  }
});
app.post(
  "/api/media",
  authMiddleware,
  mediaUpload.array("files", 20),
  async (req, res) => {
    try {
      const { title, type, description } = req.body;
      if (!type) return res.status(400).json({ error: "Type required" });
      const files =
        req.files && req.files.length ? req.files : req.file ? [req.file] : [];
      if (!files.length && !title)
        return res.status(400).json({ error: "Title and file required" });

      const branch = req.user.branch || null;
      const savedMedia = [];

      // Support multiple files
      const fileList = files.length ? files : [null];
      for (let i = 0; i < fileList.length; i++) {
        const file = fileList[i];
        const mediaTitle =
          files.length > 1 ? `${title || type} (${i + 1})` : title || type;
        let fileInfo = {};
        if (file) {
          const cloudinaryUrl = await new Promise((resolve, reject) => {
            const stream = cloudinary.uploader.upload_stream(
              { folder: "mor-system/media", resource_type: "auto" },
              (error, result) => {
                if (error) return reject(error);
                resolve(result.secure_url);
              },
            );
            stream.end(file.buffer);
          });
          fileInfo = {
            fileName: file.originalname,
            filePath: cloudinaryUrl,
            fileSize: file.size,
            mimeType: file.mimetype,
          };
        }
        const media = new Media({
          title: mediaTitle,
          type,
          description,
          branch,
          ...fileInfo,
          uploadedBy: req.user._id,
          uploadedByName: req.user.fullName,
        });
        await media.save();
        savedMedia.push(media);
      }
      res
        .status(201)
        .json(savedMedia.length === 1 ? savedMedia[0] : savedMedia);
    } catch (error) {
      res.status(500).json({ error: "Server error" });
    }
  },
);
app.delete("/api/media/:id", authMiddleware, async (req, res) => {
  try {
    const media = await Media.findById(req.params.id);
    if (!media) return res.status(404).json({ error: "Media not found" });
    await Media.findByIdAndDelete(req.params.id);
    res.json({ message: "Media deleted" });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== ACTIVITY LOGS ==========
app.get("/api/activity-logs", authMiddleware, async (req, res) => {
  try {
    const { limit = 100 } = req.query;
    let query = {};
    // Branch Head Shepherd sees their branch logs + any logs where branch is unset
    if (req.user.role === "Branch Head Shepherd" && req.user.branch) {
      query = {
        $or: [{ branch: req.user.branch }, { branch: null }, { branch: "" }],
      };
    } else if (req.user.role === "Group Leader") {
      // Group leaders see all logs — client filters by group member names
      query = {};
    }
    const logs = await ActivityLog.find(query)
      .sort({ createdAt: -1 })
      .limit(parseInt(limit))
      .lean();

    // Enrich missing photos from User (and Member as fallback)
    const needPhoto = logs.filter((l) => !l.userPhoto);
    if (needPhoto.length) {
      const userIds = [
        ...new Set(
          needPhoto
            .map((l) => (l.user ? String(l.user) : null))
            .filter(Boolean),
        ),
      ];
      const names = [
        ...new Set(
          needPhoto.map((l) => l.userName).filter((n) => n && n !== "System"),
        ),
      ];
      const photoByUserId = {};
      const photoByName = {};
      if (userIds.length) {
        const users = await User.find(
          { _id: { $in: userIds }, profilePhoto: { $exists: true, $ne: "" } },
          { profilePhoto: 1 },
        ).lean();
        users.forEach((u) => {
          photoByUserId[String(u._id)] = u.profilePhoto;
        });
      }
      if (names.length) {
        const [usersByName, membersByName] = await Promise.all([
          User.find(
            {
              fullName: { $in: names },
              profilePhoto: { $exists: true, $ne: "" },
            },
            { fullName: 1, profilePhoto: 1 },
          ).lean(),
          Member.find(
            {
              fullName: { $in: names },
              profilePhoto: { $exists: true, $ne: "" },
            },
            { fullName: 1, profilePhoto: 1 },
          ).lean(),
        ]);
        membersByName.forEach((m) => {
          if (m.profilePhoto) photoByName[m.fullName] = m.profilePhoto;
        });
        usersByName.forEach((u) => {
          if (u.profilePhoto) photoByName[u.fullName] = u.profilePhoto;
        });
      }
      logs.forEach((l) => {
        if (l.userPhoto) return;
        if (l.user && photoByUserId[String(l.user)])
          l.userPhoto = photoByUserId[String(l.user)];
        else if (l.userName && photoByName[l.userName])
          l.userPhoto = photoByName[l.userName];
      });
    }

    res.json(logs);
  } catch (error) {
    console.error("activity-logs error:", error);
    res.status(500).json({ error: "Server error" });
  }
});
app.delete("/api/activity-logs", authMiddleware, async (req, res) => {
  try {
    await ActivityLog.deleteMany({});
    res.json({ message: "Activity logs cleared" });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== DEBUG ENDPOINT ==========
app.get("/api/debug/user", authMiddleware, async (req, res) => {
  try {
    const user = await User.findById(req.user._id).select("-password");
    res.json({
      id: user._id,
      fullName: user.fullName,
      phoneNumber: user.phoneNumber,
      role: user.role,
      branch: user.branch,
      isBranchShepherd: user.isBranchShepherd,
      isGroupLeader: user.isGroupLeader,
      isCBSLeader: user.isCBSLeader,
      isSteward: user.isSteward,
    });
  } catch (error) {
    res.status(500).json({ error: "Server error" });
  }
});

// ========== AUTOMATED CRON JOBS ==========

// ── Quarterly Membership Status Auto-Update Engine ────────────────────────
// RULES
//   Attendance COUNT   : 13 fellowship weeks per quarter (52 per year) are all
//                        recorded and shown in member / group attendance counts.
//   PERCENTAGE / STATUS: only the first 12 fellowship weeks of a quarter
//                        (48 per year) are used. The 13th week is never part of
//                        a percentage, average, performance figure or status update.
//   Status updates only run once 12 weeks are marked in the quarter, EXCEPT a
//   First Timer, who moves to Inconsistent as soon as he has attended 3 times.
//
//   UP:   First Timer → Inconsistent     : attended >= 3 times (25% of 12)  (auto)
//         Inconsistent → Semi-Consistent : >= 60% of 12 weeks               (auto)
//         Semi-Consistent → Consistent   : >= 75% of 12 weeks               (auto)
//         Consistent → Intense           : >= 90% of 12 weeks               (auto)
//         Intense → Leader               : >= 90% of 12 weeks               (PENDING — approval)
//   DOWN (unchanged from the previous engine):
//         Semi-Consistent → Inconsistent : <= 40%  (auto)
//         Consistent → Inconsistent      : <= 40%  (auto)
//         Intense → Consistent           : <= 40%  (PENDING — approval)
//         Leader → Intense               : <= 40%  (PENDING — approval)
//   A member moves at most ONE step per quarter at the 12-week evaluation.
const STATUS_ORDER = [
  "First Timer", // 0
  "Inconsistent", // 1
  "Semi-Consistent", // 2
  "Consistent", // 3
  "Intense", // 4
  "Leader", // 5
];
const ATTENDANCE_WEEKS_PER_QUARTER = 13; // counted for attendance totals
const SESSIONS_PER_QUARTER = 12; // used for percentage / average / status
let FIRST_TIMER_MIN_ATTENDANCE = 3; // default; overridden from Criteria when available
async function loadFirstTimerMinAttendance() {
  try {
    const doc = await Criteria.findOne({ key: "global" })
      .select("firstTimerMinAttendance")
      .lean();
    if (doc && doc.firstTimerMinAttendance != null) {
      const n = Math.floor(Number(doc.firstTimerMinAttendance));
      if (Number.isFinite(n) && n >= 1 && n <= 12)
        FIRST_TIMER_MIN_ATTENDANCE = n;
    }
  } catch (e) {
    console.error("loadFirstTimerMinAttendance:", e.message);
  }
  return FIRST_TIMER_MIN_ATTENDANCE;
}
const PROMOTION_RULES = {
  Inconsistent: { to: "Semi-Consistent", minPct: 60, pending: false },
  "Semi-Consistent": { to: "Consistent", minPct: 75, pending: false },
  Consistent: { to: "Intense", minPct: 90, pending: false },
  Intense: { to: "Leader", minPct: 90, pending: true },
};

function getQuarterLabel(date) {
  const q = Math.floor(date.getUTCMonth() / 3) + 1;
  return `Q${q} ${date.getUTCFullYear()}`;
}

// start inclusive, end EXCLUSIVE (UTC) — attendance dates are stored as UTC midnight
function getQuarterDateRange(date) {
  const year = date.getUTCFullYear();
  const q = Math.floor(date.getUTCMonth() / 3);
  return {
    start: new Date(Date.UTC(year, q * 3, 1)),
    end: new Date(Date.UTC(year, q * 3 + 3, 1)),
  };
}

// First Timer → Inconsistent once he has attended 3 times in the quarter
function evalFirstTimer(status, attendedSoFar) {
  if (status === "First Timer" && attendedSoFar >= FIRST_TIMER_MIN_ATTENDANCE)
    return { toStatus: "Inconsistent", pending: false };
  return null;
}

// 12-week promotion. pct is attended/12*100 over the first 12 weeks only.
function evalStatusUp(status, pct) {
  const rule = PROMOTION_RULES[status];
  if (rule && pct >= rule.minPct)
    return { toStatus: rule.to, pending: rule.pending };
  return null;
}

// 12-week demotion
function evalStatusDown(status, pct) {
  // First Timer excluded. Discipleship excluded.
  if (status === "First Timer" || status === "Discipleship") return null;
  if (status === "Semi-Consistent" && pct <= 40)
    return { toStatus: "Inconsistent", pending: false };
  if (status === "Consistent" && pct <= 40)
    return { toStatus: "Inconsistent", pending: false };
  if (status === "Intense" && pct <= 40)
    return { toStatus: "Consistent", pending: true };
  if (status === "Leader" && pct <= 40)
    return { toStatus: "Intense", pending: true };
  return null;
}

const attDateKey = (d) => new Date(d).toISOString().slice(0, 10);
const GENERIC_GROUP_VALUES = [null, "", "all", "All", "ALL", "All Groups"];

/**
 * All fellowship sessions that count for a group in a quarter, one entry per
 * calendar date, oldest first. Includes "All Groups" sessions of the same branch.
 * Shared-session placeholders (all absent) are included on purpose: they count as
 * weeks the group was absent. Callers decide whether the group has STARTED marking.
 * Returns [{ key, ids:Set, names:Set }]
 */
async function loadGroupQuarterSessions(group, start, end) {
  const docs = await Attendance.find({
    type: "fellowship",
    date: { $gte: start, $lt: end },
    $or: [{ group: group.name }, { group: { $in: GENERIC_GROUP_VALUES } }],
  })
    .select(
      "date group branch records.memberId records.memberName records.status",
    )
    .lean();

  const byDate = new Map();
  for (const doc of docs) {
    const isGeneric = GENERIC_GROUP_VALUES.includes(doc.group);
    if (isGeneric && doc.branch && group.branch && doc.branch !== group.branch)
      continue;
    const key = attDateKey(doc.date);
    if (!byDate.has(key))
      byDate.set(key, { key, ids: new Set(), names: new Set() });
    const slot = byDate.get(key);
    for (const r of doc.records || []) {
      if (r.status !== "present") continue;
      if (r.memberId) slot.ids.add(String(r.memberId));
      if (r.memberName) slot.names.add(r.memberName);
    }
  }
  return [...byDate.values()].sort((a, b) => (a.key < b.key ? -1 : 1));
}

const wasPresent = (member, slot) =>
  slot.ids.has(String(member._id)) || slot.names.has(member.fullName);

async function runQuarterlyStatusUpdate(quarterDate) {
  const quarterLabel = getQuarterLabel(quarterDate);
  const { start, end } = getQuarterDateRange(quarterDate);
  await loadFirstTimerMinAttendance();
  console.log(
    `⚙️  Running quarterly status update for ${quarterLabel} (${start.toISOString().slice(0, 10)} → ${end.toISOString().slice(0, 10)} excl.) [First Timer min attendances: ${FIRST_TIMER_MIN_ATTENDANCE}]`,
  );

  try {
    const groups = await Group.find();
    let totalProcessed = 0,
      totalUpdated = 0,
      totalPending = 0;

    for (const group of groups) {
      // let waiting HTTP requests run between groups (this job is CPU heavy)
      await new Promise((resolve) => setImmediate(resolve));
      const members = await Member.find({
        group: group.name,
        membershipStatus: { $in: STATUS_ORDER },
      }).lean();
      if (!members.length) continue;

      const sessions = await loadGroupQuarterSessions(group, start, end);
      console.log(
        `   ↳ ${group.name}: ${members.length} member(s), ${sessions.length} fellowship week(s) recorded in ${quarterLabel}`,
      );
      if (!sessions.length) continue;

      // Placeholder weeks (created by shared sessions) count as absent weeks, but
      // a group that has not marked ANYONE present this quarter has not started,
      // so no automatic status update may take effect for it.
      if (!sessions.some((s) => s.ids.size > 0 || s.names.size > 0)) {
        console.log(
          `   ↳ ${group.name}: nothing marked in ${quarterLabel} — skipped`,
        );
        continue;
      }

      // Only the first 12 weeks count toward percentage / status.
      const counted = sessions.slice(0, SESSIONS_PER_QUARTER);
      const reached12Weeks = counted.length >= SESSIONS_PER_QUARTER;

      const groupLeaderUser = await User.findOne({
        group: group.name,
        role: "Group Leader",
        ...(group.branch ? { branch: group.branch } : {}),
      });
      const headShepherds = await User.find({
        $or: [
          { role: "Head Shepherd" },
          ...(group.branch
            ? [{ role: "Branch Head Shepherd", branch: group.branch }]
            : []),
        ],
        approvalStatus: { $ne: "pending" },
      });

      // Create the StatusUpdate, apply it when automatic, log + notify.
      const applyChange = async (
        member,
        fromStatus,
        result,
        trigger,
        attended,
        pct,
      ) => {
        const direction =
          STATUS_ORDER.indexOf(result.toStatus) >
          STATUS_ORDER.indexOf(fromStatus)
            ? "up"
            : "down";

        const existing = await StatusUpdate.findOne({
          memberId: member._id,
          quarter: quarterLabel,
          toStatus: result.toStatus,
        });
        if (existing) return false;

        const updateStatus = result.pending ? "pending" : "auto";
        const record = await StatusUpdate.create({
          memberId: member._id,
          memberName: member.fullName,
          memberPhone: member.phoneNumber,
          group: group.name,
          branch: member.branch || group.branch || "MOR Head Quarter",
          fromStatus,
          toStatus: result.toStatus,
          direction,
          attendancePct: pct,
          attended,
          totalSessions: SESSIONS_PER_QUARTER,
          quarter: quarterLabel,
          trigger,
          status: updateStatus,
          appliedAt: updateStatus === "auto" ? new Date() : undefined,
        });

        if (updateStatus === "auto") {
          await Member.findByIdAndUpdate(member._id, {
            membershipStatus: result.toStatus,
          });
          await User.findOneAndUpdate(
            { phoneNumber: member.phoneNumber },
            { membershipStatus: result.toStatus },
          );
          totalUpdated++;
          await writeStatusLog({
            memberId: member._id,
            memberName: member.fullName,
            memberPhone: member.phoneNumber,
            group: group.name,
            branch: member.branch || group.branch || "MOR Head Quarter",
            fromStatus,
            toStatus: result.toStatus,
            direction,
            attendancePct: pct,
            attended,
            totalSessions: SESSIONS_PER_QUARTER,
            quarter: quarterLabel,
            changeType: "auto",
            statusUpdateRef: record._id,
          });
        } else {
          totalPending++;
        }

        const dirEmoji = direction === "up" ? "📈" : "📉";
        const dirWord = direction === "up" ? "promoted" : "demoted";
        const pendNote = result.pending ? " (Pending approval)" : "";
        const pctStr =
          trigger === "first-timer-3"
            ? `${attended} attendances`
            : `${attended}/${SESSIONS_PER_QUARTER} (${pct}%)`;

        const memberTitle = `${dirEmoji} Your Status Update${pendNote}`;
        const memberMsg = result.pending
          ? `Your fellowship attendance for ${quarterLabel} was ${pctStr}. A status change from "${fromStatus}" to "${result.toStatus}" has been submitted and is pending approval.`
          : `Based on your fellowship attendance for ${quarterLabel} (${pctStr}), your membership status has been updated from "${fromStatus}" to "${result.toStatus}".`;
        const leaderTitle = `${dirEmoji} Status Update — ${member.fullName}${pendNote}`;
        const leaderMsg = result.pending
          ? `${member.fullName} (${group.name} Group) has a pending status change from "${fromStatus}" to "${result.toStatus}" for ${quarterLabel} (attendance: ${pctStr}). Please review and approve or reject in the Status Updates section.`
          : `${member.fullName} in ${group.name} Group has been ${dirWord} from "${fromStatus}" to "${result.toStatus}" for ${quarterLabel} (attendance: ${pctStr}).`;

        const memberUser = await User.findOne({
          phoneNumber: member.phoneNumber,
        });
        if (memberUser)
          await sendSystemNotification(
            memberTitle,
            memberMsg,
            "personal",
            null,
            memberUser._id,
          );
        if (groupLeaderUser)
          await sendSystemNotification(
            leaderTitle,
            leaderMsg,
            "personal",
            null,
            groupLeaderUser._id,
          );
        await Promise.all(
          headShepherds.map((hs) =>
            sendSystemNotification(
              leaderTitle,
              leaderMsg,
              "personal",
              null,
              hs._id,
            ),
          ),
        );
        await logActivity(
          `STATUS_${direction.toUpperCase()}${result.pending ? "_PENDING" : "_AUTO"}`,
          null,
          `${member.fullName} (${group.name}): ${fromStatus} → ${result.toStatus} | ${pctStr} | ${quarterLabel}${result.pending ? " [PENDING]" : ""}`,
        );
        return true;
      };

      for (const member of members) {
        totalProcessed++;
        let currentStatus = member.membershipStatus;

        // ── Step 1: First Timer → Inconsistent after 3 attendances (any week) ──
        const attendedSoFar = sessions.filter((s) =>
          wasPresent(member, s),
        ).length;
        const ft = evalFirstTimer(currentStatus, attendedSoFar);
        if (ft) {
          const pct = parseFloat(
            ((attendedSoFar / SESSIONS_PER_QUARTER) * 100).toFixed(1),
          );
          if (
            await applyChange(
              member,
              currentStatus,
              ft,
              "first-timer-3",
              attendedSoFar,
              pct,
            )
          )
            currentStatus = ft.toStatus;
        }

        // ── Step 2: 12-week evaluation (only once 12 weeks are marked) ──
        if (!reached12Weeks) continue;

        // One 12-week move per member per quarter
        const done =
          (await StatusUpdate.findOne({
            memberId: member._id,
            quarter: quarterLabel,
            fromStatus: { $ne: "First Timer" },
            $or: [{ trigger: "quarterly" }, { trigger: { $exists: false } }],
          })) ||
          (await StatusChangeLog.findOne({
            memberId: member._id,
            quarter: quarterLabel,
            changeType: { $in: ["auto", "approved"] },
            direction: { $in: ["up", "down"] },
            fromStatus: { $ne: "First Timer" },
          }));
        if (done) continue;

        const attended12 = counted.filter((s) => wasPresent(member, s)).length;
        const pct = parseFloat(
          ((attended12 / SESSIONS_PER_QUARTER) * 100).toFixed(1),
        );
        const result =
          evalStatusUp(currentStatus, pct) ||
          evalStatusDown(currentStatus, pct);
        if (!result) continue;
        await applyChange(
          member,
          currentStatus,
          result,
          "quarterly",
          attended12,
          pct,
        );
      }
    }

    console.log(
      `✅ Quarterly status update complete: ${totalProcessed} checked, ${totalUpdated} auto-updated, ${totalPending} pending approval`,
    );
    return { totalProcessed, totalUpdated, totalPending };
  } catch (e) {
    console.error("❌ Quarterly status update error:", e.message);
    throw e;
  }
}

// ── 12-week percentage rule for reports ─────────────────────────────────────
// Attendance COUNTS use every recorded fellowship week (13 per quarter, 52 per
// year). Percentages, averages and performance use only the first 12 weeks of
// each quarter (48 per year). This marks every fellowship session with
// `_counted` = true when its week is one of the first 12 of its group + quarter.
function flagCountedFellowshipSessions(
  sessions,
  perQuarter = SESSIONS_PER_QUARTER,
) {
  const isGeneric = (g) => GENERIC_GROUP_VALUES.includes(g);
  const qKey = (d) => {
    const x = new Date(d);
    return x.getUTCFullYear() + "-Q" + (Math.floor(x.getUTCMonth() / 3) + 1);
  };
  const allDates = {},
    genericDates = {},
    groupDates = {};
  const add = (map, k, v) => (map[k] || (map[k] = new Set())).add(v);
  sessions.forEach((s) => {
    const q = qKey(s.date),
      dk = attDateKey(s.date);
    add(allDates, q, dk);
    if (isGeneric(s.group)) add(genericDates, q, dk);
    else add(groupDates, s.group + "|" + q, dk);
  });
  const firstN = (set) => new Set([...set].sort().slice(0, perQuarter));
  const cache = {};
  const counted = (key, set) => cache[key] || (cache[key] = firstN(set));
  sessions.forEach((s) => {
    const q = qKey(s.date),
      dk = attDateKey(s.date);
    if (isGeneric(s.group)) {
      s._counted = counted("all|" + q, allDates[q]).has(dk);
    } else {
      const k = s.group + "|" + q;
      const union = new Set([
        ...(groupDates[k] || []),
        ...(genericDates[q] || []),
      ]);
      s._counted = counted("g|" + k, union).has(dk);
    }
  });
  return sessions;
}

// Run on the 1st day of Jan, Apr, Jul, Oct at 08:00 server time (start of next quarter)
cron.schedule("0 8 1 1,4,7,10 *", async () => {
  const prevQtrDate = new Date();
  prevQtrDate.setMonth(prevQtrDate.getMonth() - 1); // roll back to the quarter just ended
  const prevQtrLabel = getQuarterLabel(prevQtrDate);

  // ── Expire any pending StatusUpdate records from the quarter that just closed ──
  // A pending record that reaches quarter-end without GL approval means the member
  // stays at their original (fromStatus) — no status change is applied.
  // We mark the record as "rejected" with an automatic note so it no longer
  // appears as actionable and the UI can display the correct outcome.
  try {
    const expiredPending = await StatusUpdate.find({
      quarter: prevQtrLabel,
      status: "pending",
    });
    for (const rec of expiredPending) {
      rec.status = "rejected";
      rec.rejectionNote =
        "Quarter ended without approval — member kept original status (" +
        rec.fromStatus +
        ").";
      rec.reviewedAt = new Date();
      await rec.save();
      // Log the expiry so the Status Change Log reflects it
      await writeStatusLog({
        memberId: rec.memberId,
        memberName: rec.memberName,
        memberPhone: rec.memberPhone,
        group: rec.group,
        branch: rec.branch,
        fromStatus: rec.fromStatus,
        toStatus: rec.fromStatus, // kept at original
        direction: "none",
        attendancePct: rec.attendancePct,
        attended: rec.attended,
        totalSessions: rec.totalSessions,
        quarter: prevQtrLabel,
        changeType: "auto",
        statusUpdateRef: rec._id,
      });
      console.log(
        `⏰ Expired pending: ${rec.memberName} stayed at ${rec.fromStatus} (${prevQtrLabel})`,
      );
    }
    if (expiredPending.length)
      console.log(
        `⏰ Expired ${expiredPending.length} pending record(s) for ${prevQtrLabel}`,
      );
  } catch (e) {
    console.error("❌ Error expiring pending records:", e.message);
  }

  await runQuarterlyStatusUpdate(prevQtrDate);
});

// ── Status Update API endpoints ──────────────────────────────────────────────

// GET /api/status-updates — list for the requesting GL's group (or all for HS)
app.get("/api/status-updates", authMiddleware, async (req, res) => {
  try {
    const { quarter, status, group } = req.query;
    const query = {};
    if (req.user.role === "Group Leader") {
      query.group = req.user.group;
    } else if (req.user.role === "Branch Head Shepherd") {
      query.branch = req.user.branch;
    }
    if (quarter) query.quarter = quarter;
    if (status) query.status = status;
    if (
      group &&
      [
        "Head Shepherd",
        "Branch Head Shepherd",
        "System Admin",
        "CBS Coordinator",
        "Evangelism Coordinator",
      ].includes(req.user.role)
    ) {
      query.group = group;
    }
    // default stays 300; the printed report asks for more so no group is truncated
    const limit = Math.min(
      Math.max(parseInt(req.query.limit, 10) || 300, 1),
      5000,
    );
    const updates = await StatusUpdate.find(query)
      .sort({ createdAt: -1 })
      .limit(limit)
      .lean();
    res.json(updates);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// POST /api/status-updates — create a pending record from the GL frontend.
// The quarterly engine normally does this via cron, but the GL register
// also creates pending records on-the-fly so the Review button appears
// without waiting for the cron. Duplicates are silently ignored.
app.post(
  "/api/status-updates",
  authMiddleware,
  roleMiddleware(
    "Group Leader",
    "Head Shepherd",
    "Branch Head Shepherd",
    "System Admin",
  ),
  async (req, res) => {
    try {
      const {
        memberId,
        memberName,
        memberPhone,
        group,
        branch,
        fromStatus,
        toStatus,
        direction,
        attendancePct,
        attended,
        totalSessions,
        quarter,
        status,
      } = req.body;

      // Only allow pending records through this endpoint — auto records are
      // written by the engine or the status-change-log endpoint.
      if (status !== "pending") {
        return res
          .status(400)
          .json({ error: "Only pending records can be created here." });
      }

      // Prevent duplicates: same member + quarter + toStatus
      const existing = await StatusUpdate.findOne({
        memberId,
        quarter,
        toStatus,
      });
      if (existing) return res.json(existing); // return the existing record silently

      const record = await StatusUpdate.create({
        memberId,
        memberName,
        memberPhone,
        group: group || req.user.group,
        branch: branch || req.user.branch || "MOR Head Quarter",
        fromStatus,
        toStatus,
        direction,
        attendancePct,
        attended,
        totalSessions: totalSessions || 12,
        quarter,
        trigger: "quarterly",
        status: "pending",
      });
      res.status(201).json(record);
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  },
);

// POST /api/status-updates/run — manual trigger (HS/Admin only)
app.post(
  "/api/status-updates/run",
  authMiddleware,
  roleMiddleware("Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const { quarter } = req.body; // optional: "Q1 2025" → parse year+qtr
      let targetDate = new Date();
      if (quarter) {
        const [q, yr] = quarter.split(" ");
        const qIdx = { Q1: 0, Q2: 1, Q3: 2, Q4: 3 }[q] || 0;
        targetDate = new Date(parseInt(yr), qIdx * 3 + 1, 1);
      } else {
        targetDate.setMonth(targetDate.getMonth() - 1);
      }
      const result = await runQuarterlyStatusUpdate(targetDate);
      res.json({ success: true, ...result });
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  },
);

// PATCH /api/status-updates/:id/review — GL approves or rejects a pending update
app.patch(
  "/api/status-updates/:id/review",
  authMiddleware,
  roleMiddleware("Group Leader", "Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const { action, note } = req.body; // action: "approve" | "reject"
      const record = await StatusUpdate.findById(req.params.id);
      if (!record) return res.status(404).json({ error: "Record not found" });
      if (record.status !== "pending")
        return res.status(400).json({ error: "Not pending" });
      if (req.user.role === "Group Leader" && record.group !== req.user.group)
        return res.status(403).json({ error: "Not your group" });

      record.status = action === "approve" ? "approved" : "rejected";
      record.reviewedBy = req.user._id;
      record.reviewedByName = req.user.fullName;
      record.reviewedAt = new Date();
      record.rejectionNote = action === "reject" ? note || "" : undefined;
      if (action === "approve") record.appliedAt = new Date();
      await record.save();

      if (action === "approve") {
        await Member.findByIdAndUpdate(record.memberId, {
          membershipStatus: record.toStatus,
        });
        await User.findOneAndUpdate(
          { phoneNumber: record.memberPhone },
          { membershipStatus: record.toStatus },
        );
        // ── Log approved change to StatusChangeLog ──
        await writeStatusLog({
          memberId: record.memberId,
          memberName: record.memberName,
          memberPhone: record.memberPhone,
          group: record.group,
          branch: record.branch,
          fromStatus: record.fromStatus,
          toStatus: record.toStatus,
          direction: record.direction,
          attendancePct: record.attendancePct,
          attended: record.attended,
          totalSessions: record.totalSessions,
          quarter: record.quarter,
          changeType: "approved",
          changedBy: req.user._id,
          changedByName: req.user.fullName,
          statusUpdateRef: record._id,
        });
        // Notify member of approval
        const memberUser = await User.findOne({
          phoneNumber: record.memberPhone,
        });
        if (memberUser) {
          const dirEmoji = record.direction === "up" ? "📈" : "📉";
          await sendSystemNotification(
            `${dirEmoji} Status Update Approved`,
            `Your membership status has been updated from "${record.fromStatus}" to "${record.toStatus}" for ${record.quarter}. Approved by ${req.user.fullName}.`,
            "personal",
            null,
            memberUser._id,
          );
        }
        // Notify Head Shepherds + the Branch Shepherd for this member's branch
        const [headShepherds, branchShepherds] = await Promise.all([
          User.find(
            {
              role: "Head Shepherd",
              approvalStatus: { $ne: "pending" },
            },
            { _id: 1 },
          ).lean(),
          record.branch
            ? User.find(
                {
                  role: "Branch Head Shepherd",
                  branch: record.branch,
                  approvalStatus: { $ne: "pending" },
                },
                { _id: 1 },
              ).lean()
            : Promise.resolve([]),
        ]);
        await Promise.all(
          [...headShepherds, ...branchShepherds].map((hs) =>
            sendSystemNotification(
              `✅ Status Approved — ${record.memberName}`,
              `${req.user.fullName} approved the status change for ${record.memberName} (${record.group}): "${record.fromStatus}" → "${record.toStatus}" (${record.quarter}).`,
              "personal",
              null,
              hs._id,
            ),
          ),
        );
      } else {
        // Notify member of rejection
        const memberUser = await User.findOne({
          phoneNumber: record.memberPhone,
        });
        if (memberUser) {
          await sendSystemNotification(
            `ℹ️ Status Review Update`,
            `Your pending status change from "${record.fromStatus}" to "${record.toStatus}" for ${record.quarter} was reviewed by ${req.user.fullName}.${note ? " Note: " + note : ""}`,
            "personal",
            null,
            memberUser._id,
          );
        }
      }

      await logActivity(
        `STATUS_${action.toUpperCase()}`,
        req.user,
        `${record.memberName} (${record.group}): ${record.fromStatus} → ${record.toStatus} | ${record.quarter}`,
      );

      res.json({ success: true, record });
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  },
);

// GET /api/status-updates/quarters — list distinct quarters available
app.get("/api/status-updates/quarters", authMiddleware, async (req, res) => {
  try {
    const quarters = await StatusUpdate.distinct("quarter");
    res.json(quarters.sort().reverse());
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ── GET /api/status-change-log — fetch the audit log ─────────────────────────
// GL sees their own group; HS/Admin see all or filtered by group/quarter
app.get("/api/status-change-log", authMiddleware, async (req, res) => {
  try {
    const { quarter, group, changeType, limit = 500 } = req.query;
    const query = {};

    // Scope by role
    if (req.user.role === "Group Leader") {
      query.group = req.user.group;
    } else if (req.user.role === "Branch Head Shepherd") {
      query.branch = req.user.branch;
    }

    // Optional filters from query string
    if (quarter) query.quarter = quarter;
    if (changeType) query.changeType = changeType;
    if (
      group &&
      [
        "Head Shepherd",
        "Branch Head Shepherd",
        "System Admin",
        "CBS Coordinator",
        "Evangelism Coordinator",
      ].includes(req.user.role)
    ) {
      query.group = group;
    }

    const logs = await StatusChangeLog.find(query)
      .sort({ loggedAt: -1 })
      .limit(parseInt(limit));

    res.json(logs);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ── GET /api/status-change-log/quarters — distinct quarters in the log ─────────
app.get("/api/status-change-log/quarters", authMiddleware, async (req, res) => {
  try {
    const query = {};
    if (req.user.role === "Group Leader") query.group = req.user.group;
    else if (req.user.role === "Branch Head Shepherd")
      query.branch = req.user.branch;
    const quarters = await StatusChangeLog.distinct("quarter", query);
    res.json(quarters.sort().reverse());
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ── POST /api/status-change-log — frontend-triggered save (e.g. register auto-detect) ──
// The register shows auto-detected changes visually; this endpoint saves them to the DB
// so they appear in the log even before the quarterly engine runs.
app.post(
  "/api/status-change-log",
  authMiddleware,
  roleMiddleware("Group Leader", "Head Shepherd", "System Admin"),
  async (req, res) => {
    try {
      const {
        memberId,
        memberName,
        memberPhone,
        group,
        branch,
        fromStatus,
        toStatus,
        direction,
        attendancePct,
        attended,
        totalSessions,
        quarter,
        changeType,
        statusUpdateRef,
      } = req.body;

      // Prevent duplicate entries for same member + quarter + toStatus + changeType
      const existing = await StatusChangeLog.findOne({
        memberId,
        quarter,
        toStatus,
        changeType,
      });
      if (existing) return res.json({ duplicate: true, log: existing });

      // One 12-week move per member per quarter (First Timer's 3-attendance move is separate).
      // Stops a page reload from cascading a member up several steps in one quarter.
      if (changeType === "auto" && fromStatus !== "First Timer") {
        const movedAlready =
          (await StatusUpdate.findOne({
            memberId,
            quarter,
            fromStatus: { $ne: "First Timer" },
            $or: [{ trigger: "quarterly" }, { trigger: { $exists: false } }],
          })) ||
          (await StatusChangeLog.findOne({
            memberId,
            quarter,
            changeType: { $in: ["auto", "approved"] },
            direction: { $in: ["up", "down"] },
            fromStatus: { $ne: "First Timer" },
          }));
        if (movedAlready)
          return res.json({
            duplicate: true,
            reason: "already moved this quarter",
          });
      }

      // If changeType is "auto" — also apply to Member + User records immediately
      if (changeType === "auto") {
        const member = await Member.findById(memberId);
        if (!member) return res.status(404).json({ error: "Member not found" });
        if (req.user.role === "Group Leader" && member.group !== req.user.group)
          return res.status(403).json({ error: "Not your group" });

        await Member.findByIdAndUpdate(memberId, {
          membershipStatus: toStatus,
        });
        await User.findOneAndUpdate(
          { phoneNumber: memberPhone },
          { membershipStatus: toStatus },
        );
        // Record the move so the server engine never promotes the same member a
        // second step in this quarter (First Timer 3-attendance move is tracked apart
        // from the 12-week move).
        try {
          const dupe = await StatusUpdate.findOne({
            memberId,
            quarter,
            toStatus,
          });
          if (!dupe)
            await StatusUpdate.create({
              memberId,
              memberName,
              memberPhone,
              group: group || req.user.group,
              branch: branch || member.branch || "MOR Head Quarter",
              fromStatus,
              toStatus,
              direction,
              attendancePct: attendancePct ?? 0,
              attended: attended ?? 0,
              totalSessions: 12,
              quarter: quarter || currentQuarterLabel(),
              trigger:
                fromStatus === "First Timer" ? "first-timer-3" : "quarterly",
              status: "auto",
              appliedAt: new Date(),
            });
        } catch (e) {
          console.error("StatusUpdate marker error:", e.message);
        }
      }

      const log = await writeStatusLog({
        memberId,
        memberName,
        memberPhone,
        group: group || req.user.group,
        branch: branch || "MOR Head Quarter",
        fromStatus,
        toStatus,
        direction,
        attendancePct: attendancePct ?? null,
        attended: attended ?? null,
        totalSessions: totalSessions ?? null,
        quarter: quarter || currentQuarterLabel(),
        changeType: changeType || "manual",
        changedBy: req.user._id,
        changedByName: req.user.fullName,
        statusUpdateRef: statusUpdateRef || null,
      });

      await logActivity(
        `STATUS_LOG_${(changeType || "manual").toUpperCase()}`,
        req.user,
        `${memberName}: ${fromStatus} → ${toStatus} | ${quarter}`,
      );

      res.status(201).json({ success: true });
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  },
);

cron.schedule("0 7 * * 1", async () => {
  try {
    console.log("⏰ Running weekly inconsistency check...");
    const fourWeeksAgo = new Date();
    fourWeeksAgo.setDate(fourWeeksAgo.getDate() - 28);
    const groups = await Group.find();
    for (const group of groups) {
      const members = await Member.find({ group: group.name });
      const [fellowshipAtt, cbsAtt, evangelismAtt] = await Promise.all([
        Attendance.find({
          type: "fellowship",
          group: group.name,
          date: { $gte: fourWeeksAgo },
        }),
        Attendance.find({ type: "cbs", date: { $gte: fourWeeksAgo } }),
        Attendance.find({
          type: "evangelism",
          group: group.name,
          date: { $gte: fourWeeksAgo },
        }),
      ]);
      const inconsistent = [];
      for (const member of members) {
        const fCount = fellowshipAtt.filter((a) =>
          a.records.some(
            (r) => r.memberName === member.fullName && r.status === "present",
          ),
        ).length;
        const cCount = cbsAtt.filter((a) =>
          a.records.some(
            (r) => r.memberName === member.fullName && r.status === "present",
          ),
        ).length;
        const eCount = evangelismAtt.filter((a) =>
          a.records.some(
            (r) => r.memberName === member.fullName && r.status === "present",
          ),
        ).length;
        const issues = [];
        if (fellowshipAtt.length > 0 && fCount / fellowshipAtt.length < 0.5)
          issues.push(`Fellowship: ${fCount}/${fellowshipAtt.length}`);
        if (cbsAtt.length > 0 && cCount / cbsAtt.length < 0.5)
          issues.push(`CBS: ${cCount}/${cbsAtt.length}`);
        if (evangelismAtt.length > 0 && eCount / evangelismAtt.length < 0.5)
          issues.push(`Evangelism: ${eCount}/${evangelismAtt.length}`);
        if (issues.length > 0)
          inconsistent.push({
            name: member.fullName,
            phone: member.phoneNumber,
            issues,
          });
      }
      if (inconsistent.length > 0) {
        const bodyText = inconsistent
          .map((m) => `• ${m.name} (${m.phone}): ${m.issues.join(", ")}`)
          .join("\n");
        await Report.create({
          title: `Weekly Inconsistency Report — ${group.name} Group`,
          type: "inconsistency",
          scope: "group",
          targetGroup: group.name,
          body: `Members with below 50% attendance in the last 4 weeks:\n\n${bodyText}`,
          data: { inconsistent },
          period: { start: fourWeeksAgo, end: new Date() },
          sentByName: "MOR System",
        });
        await sendSystemNotification(
          `⚠️ ${group.name} Inconsistency Report`,
          `${inconsistent.length} member(s) in ${group.name} group have inconsistent attendance.`,
          "report",
          group.name,
          null,
          group.branch || null,
        );
      }
    }
    console.log("✅ Weekly inconsistency check complete");
  } catch (e) {
    console.error("Cron error:", e.message);
  }
});

cron.schedule("* * * * *", async () => {
  try {
    const now = new Date();
    const day = now.getUTCDay();
    const hhmm = `${String(now.getUTCHours()).padStart(2, "0")}:${String(now.getUTCMinutes()).padStart(2, "0")}`;
    const schedules = await NotifSchedule.find({ isActive: true }).lean();
    for (const sched of schedules) {
      const days =
        Array.isArray(sched.daysOfWeek) && sched.daysOfWeek.length
          ? sched.daysOfWeek
          : sched.schedule?.dayOfWeek !== undefined
            ? [sched.schedule.dayOfWeek]
            : [];
      const times =
        Array.isArray(sched.times) && sched.times.length
          ? sched.times
          : sched.schedule?.hourUTC !== undefined
            ? [`${String(sched.schedule.hourUTC).padStart(2, "0")}:00`]
            : [];
      if (!days.includes(day) || !times.includes(hhmm)) continue;
      const sendKey = `${now.toISOString().slice(0, 10)}-${hhmm}`;
      // Avoid duplicate sends if a hosting platform briefly runs overlapping workers.
      if (sched.lastSentKey === sendKey) continue;
      const notification = await Notification.create({
        title: sched.title,
        message: sched.message,
        type: "reminder",
        targetGroup:
          sched.targetScope === "group" ? sched.targetGroup : undefined,
        targetBranch:
          sched.targetScope === "branch" || sched.targetScope === "group"
            ? sched.targetBranch
            : undefined,
        sentBy: sched.createdBy,
        sentByName: "MOR Reminder",
        sentByRole: "System",
      });
      await sendPushForNotification(notification);
      await NotifSchedule.findByIdAndUpdate(sched._id, {
        lastSent: now,
        lastSentKey: sendKey,
      });
      console.log(`✅ Sent reminder: ${sched.title} at ${hhmm}`);
    }
  } catch (e) {
    console.error("Cron reminder error:", e.message);
  }
});

// ========== BIRTHDAYS ==========
// • Every approved user gets a "birthday today" notification for each member whose
//   birthday it is (except the celebrant).
// • The celebrant gets a personal, Godly birthday wish (push + in-app).
// • The app itself shows the celebrant a full-screen wish with confetti and music
//   when they open it (GET /api/birthday/today) — see public/birthday-client.js.
// Dates are matched on month/day in UTC (Africa/Freetown is UTC+0). Feb 29
// birthdays are celebrated on Feb 28 in non-leap years.
const BirthdayLogSchema = new mongoose.Schema({
  personKey: { type: String, required: true }, // phone number (stable across Member/User)
  year: { type: Number, required: true },
  kind: { type: String, enum: ["announce", "wish"], required: true },
  createdAt: { type: Date, default: Date.now },
});
BirthdayLogSchema.index({ personKey: 1, year: 1, kind: 1 }, { unique: true });
const BirthdayLog = mongoose.model("BirthdayLog", BirthdayLogSchema);

const BIRTHDAY_SEND_FROM_HOUR_UTC = 6; // 06:00 Freetown — not in the middle of the night

function isLeapYear(y) {
  return (y % 4 === 0 && y % 100 !== 0) || y % 400 === 0;
}

/** [[month, day], ...] that count as "today" for birthdays. */
function birthdayMonthDays(date) {
  const m = date.getUTCMonth() + 1;
  const d = date.getUTCDate();
  const out = [[m, d]];
  if (m === 2 && d === 28 && !isLeapYear(date.getUTCFullYear()))
    out.push([2, 29]);
  return out;
}

function birthdayMatch(date) {
  return {
    dateOfBirth: { $type: "date" },
    $expr: {
      $or: birthdayMonthDays(date).map(([m, d]) => ({
        $and: [
          { $eq: [{ $month: "$dateOfBirth" }, m] },
          { $eq: [{ $dayOfMonth: "$dateOfBirth" }, d] },
        ],
      })),
    },
  };
}

const firstNameOf = (name) =>
  String(name || "")
    .trim()
    .split(/\s+/)[0] || "Beloved";

/**
 * Everyone whose birthday is on `date`: Members (the church's people) merged with
 * app Users by phone number. Returns [{ name, phone, group, userId }].
 */
async function findBirthdayPeople(date) {
  const match = birthdayMatch(date);
  const [members, users] = await Promise.all([
    Member.find({ ...match, approvalStatus: { $nin: ["pending", "rejected"] } })
      .select("fullName phoneNumber group")
      .lean(),
    User.find({ ...match, approvalStatus: { $ne: "pending" } })
      .select("fullName phoneNumber group")
      .lean(),
  ]);
  const byPhone = new Map();
  for (const m of members)
    byPhone.set(m.phoneNumber, {
      name: m.fullName,
      phone: m.phoneNumber,
      group: m.group || null,
      userId: null,
    });
  for (const u of users)
    if (!byPhone.has(u.phoneNumber))
      byPhone.set(u.phoneNumber, {
        name: u.fullName,
        phone: u.phoneNumber,
        group: u.group || null,
        userId: u._id,
      });
  // Attach the app account (if any) to every celebrant.
  const need = [...byPhone.values()]
    .filter((p) => !p.userId)
    .map((p) => p.phone);
  if (need.length) {
    const accounts = await User.find({
      phoneNumber: { $in: need },
      approvalStatus: { $ne: "pending" },
    })
      .select("_id phoneNumber")
      .lean();
    for (const a of accounts) {
      const p = byPhone.get(a.phoneNumber);
      if (p) p.userId = a._id;
    }
  }
  return [...byPhone.values()];
}

/** Claim a (person, year, kind) send exactly once, even across overlapping workers. */
async function claimBirthdaySend(personKey, year, kind) {
  try {
    await BirthdayLog.create({ personKey, year, kind });
    return true;
  } catch (e) {
    if (e && e.code === 11000) return false;
    throw e;
  }
}

async function runBirthdayNotifications({
  now = new Date(),
  force = false,
} = {}) {
  const summary = { celebrants: 0, wishes: 0, announcements: 0 };
  if (!force && now.getUTCHours() < BIRTHDAY_SEND_FROM_HOUR_UTC) return summary;
  const year = now.getUTCFullYear();
  const people = await findBirthdayPeople(now);
  summary.celebrants = people.length;

  for (const p of people) {
    const first = firstNameOf(p.name);

    // 1) Personal wish for the celebrant (only if they have an app account)
    if (p.userId && (await claimBirthdaySend(p.phone, year, "wish"))) {
      await sendSystemNotification(
        `🎂 Happy Birthday, ${first}!`,
        `“The Lord bless you and keep you; the Lord make His face shine upon you and be gracious to you.” (Numbers 6:24-25) Today we thank God for your life. Happy Birthday from your MOR family! 🎉🙏`,
        "personal",
        null,
        p.userId,
      );
      summary.wishes++;
    }

    // 2) Tell everybody else
    if (await announceBirthday(p, year, first)) summary.announcements++;
  }
  if (summary.celebrants)
    console.log(
      `🎂 Birthdays: ${summary.celebrants} celebrant(s), ${summary.wishes} wish(es), ${summary.announcements} announcement(s)`,
    );
  return summary;
}

async function announceBirthday(p, year, first) {
  if (!(await claimBirthdaySend(p.phone, year, "announce"))) return false;
  const notification = await Notification.create({
    title: `🎉 Birthday today: ${p.name}`,
    message: `It's ${p.name}'s birthday today${p.group ? ` (${p.group} Group)` : ""}! Join the MOR family in wishing ${first} a blessed new year filled with God's grace and joy. 🎂🙏`,
    type: "general",
    sentByName: "MOR System",
    sentByRole: "System",
    // The celebrant gets the personal wish instead of this announcement.
    deletedBy: p.userId ? [p.userId] : [],
  });
  await sendPushForNotification(notification);
  return true;
}

// 30-minute sweep (cheap + idempotent): sends at 06:00 Freetown, or as soon as a
// sleeping server wakes up later that day.
cron.schedule("*/30 * * * *", () => {
  runBirthdayNotifications().catch((e) =>
    console.error("Birthday job error:", e.message),
  );
});
setTimeout(() => {
  runBirthdayNotifications().catch((e) =>
    console.error("Birthday catch-up error:", e.message),
  );
}, 60 * 1000);

// Is it the logged-in user's birthday? (drives the in-app wish + confetti)
app.get("/api/birthday/today", authMiddleware, async (req, res) => {
  try {
    const now = new Date();
    let dob = req.user.dateOfBirth;
    if (!dob) {
      const member = await Member.findOne({ phoneNumber: req.user.phoneNumber })
        .select("dateOfBirth")
        .lean();
      dob = member && member.dateOfBirth;
    }
    const dateKey = now.toISOString().slice(0, 10);
    let isBirthday = false;
    if (
      dob instanceof Date ||
      (dob && !Number.isNaN(new Date(dob).getTime()))
    ) {
      const d = new Date(dob);
      isBirthday = birthdayMonthDays(now).some(
        ([m, day]) => d.getUTCMonth() + 1 === m && d.getUTCDate() === day,
      );
    }
    res.set("Cache-Control", "no-store");
    res.json({
      isBirthday,
      dateKey,
      fullName: req.user.fullName,
      firstName: firstNameOf(req.user.fullName),
    });
  } catch (e) {
    res.status(500).json({ error: "Could not check birthday" });
  }
});

// Manual trigger / test for Head Shepherd & System Admin.
app.post("/api/birthday/run", authMiddleware, async (req, res) => {
  if (!ALL_ACCESS_ROLES.includes(req.user.role))
    return res.status(403).json({ error: "Not allowed" });
  try {
    res.json(await runBirthdayNotifications({ force: true }));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// One-time, idempotent: birthdays no longer carry a real year anywhere in the
// system, so strip the year from every existing record (day + month are kept).
async function stripBirthYears() {
  const filter = {
    dateOfBirth: { $type: "date" },
    $expr: { $ne: [{ $year: "$dateOfBirth" }, BIRTHDAY_PLACEHOLDER_YEAR] },
  };
  const pipeline = [
    {
      $set: {
        dateOfBirth: {
          $dateFromParts: {
            year: BIRTHDAY_PLACEHOLDER_YEAR,
            month: { $month: "$dateOfBirth" },
            day: { $dayOfMonth: "$dateOfBirth" },
          },
        },
      },
    },
  ];
  const [m, u] = await Promise.all([
    Member.updateMany(filter, pipeline),
    User.updateMany(filter, pipeline),
  ]);
  const n = (m.modifiedCount || 0) + (u.modifiedCount || 0);
  if (n)
    console.log(
      `🎂 Removed birth year from ${n} record(s) (day & month kept).`,
    );
}
setTimeout(() => {
  stripBirthYears().catch((e) =>
    console.error("stripBirthYears error:", e.message),
  );
}, 10 * 1000);

// ========== DATABASE INITIALIZATION ==========
async function initializeDatabase() {
  try {
    console.log("📦 Setting up database structure...");

    // One-time migration: rename legacy "Intense Leader" status → "Intense"
    try {
      const [mRes, uRes] = await Promise.all([
        Member.updateMany(
          { membershipStatus: "Intense Leader" },
          { $set: { membershipStatus: "Intense" } },
        ),
        User.updateMany(
          { membershipStatus: "Intense Leader" },
          { $set: { membershipStatus: "Intense" } },
        ),
      ]);
      const migrated = (mRes.modifiedCount || 0) + (uRes.modifiedCount || 0);
      if (migrated)
        console.log(
          `   ✓ Migrated ${migrated} record(s) from "Intense Leader" → "Intense"`,
        );
    } catch (migErr) {
      console.warn("   ⚠ Status migration skipped:", migErr.message);
    }
    const branches = [
      "MOR Head Quarter",
      "MOR Eastern Branch",
      "MOR BO Branch",
    ];
    for (const branchName of branches) {
      if (!(await Branch.findOne({ name: branchName }))) {
        await Branch.create({
          name: branchName,
          description: branchName,
          isActive: true,
        });
        console.log(`   ✓ Created branch: ${branchName}`);
      }
    }
    const groups = ["Success", "Empowerment", "Zoe", "Favour", "Dominion"];
    for (const groupName of groups) {
      if (!(await Group.findOne({ name: groupName }))) {
        await Group.create({
          name: groupName,
          branch: "MOR Head Quarter",
          isActive: true,
          memberCount: 0,
          stewardCount: 0,
          description: `${groupName} Ministry Group`,
        });
        console.log(`   ✓ Created group: ${groupName}`);
      }
    }
    // CBS locations are no longer seeded automatically.
    // Each branch shepherd must register CBS locations manually via the dashboard.
    const defaultSchedules = [
      {
        title: "🙏 Fellowship Reminder",
        message:
          "Fellowship is today at 1 PM! Join us for worship, the Word, and fellowship together. Be there and be a blessing!",
        activityType: "fellowship",
        daysOfWeek: [6],
        times: ["09:00"],
        isActive: true,
      },
      {
        title: "📖 CBS Reminder",
        message:
          "CBS Bible Study is tonight! Come and grow in the Word of God. Let nothing keep you away from studying God's Word.",
        activityType: "cbs",
        daysOfWeek: [2],
        times: ["14:00"],
        isActive: true,
      },
      {
        title: "🕊 Evangelism Reminder",
        message:
          "Evangelism is today! Let us go out and share the Good News. Souls are waiting! Be part of this great commission.",
        activityType: "evangelism",
        daysOfWeek: [5],
        times: ["14:00"],
        isActive: true,
      },
    ];
    for (const sched of defaultSchedules) {
      if (!(await NotifSchedule.findOne({ title: sched.title }))) {
        await NotifSchedule.create(sched);
        console.log(`   ✓ Created schedule: ${sched.title}`);
      }
    }
    console.log("✅ Database initialization complete!");
  } catch (error) {
    console.error("❌ Database initialization error:", error);
  }
}

// ═══════════════════════════════════════════════════════════════
// FOLLOW-UP CHAT ENDPOINTS
// ═══════════════════════════════════════════════════════════════

// GET  /api/followup-chat/:assignmentId  — fetch all messages for a thread
app.get(
  "/api/followup-chat/:assignmentId",
  authMiddleware,
  async (req, res) => {
    try {
      const assignment = await Assignment.findById(req.params.assignmentId);
      if (!assignment)
        return res.status(404).json({ error: "Assignment not found" });

      // Verify the requester has access to this chat thread
      // Allow: the assigned member, the assignedTo leader/steward, group leaders, branch shepherds, head shepherds
      const memberRecord = await Member.findOne({
        phoneNumber: req.user.phoneNumber,
      });
      const memberId = memberRecord?._id?.toString();
      const userId = req.user._id?.toString();
      const hasAccess =
        req.user.role === "Head Shepherd" ||
        req.user.role === "Branch Head Shepherd" ||
        req.user.role === "Group Leader" ||
        assignment.memberName === req.user.fullName ||
        assignment.assignedToName === req.user.fullName ||
        (memberId &&
          [
            assignment.member?.toString(),
            assignment.assignedTo?.toString(),
          ].includes(memberId)) ||
        (userId &&
          [
            assignment.member?.toString(),
            assignment.assignedTo?.toString(),
          ].includes(userId));

      if (!hasAccess) return res.status(403).json({ error: "Access denied" });

      const messages = await FollowUpChat.find({
        assignmentId: req.params.assignmentId,
      }).sort({ createdAt: 1 });
      res.json(messages);
    } catch (e) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// POST /api/followup-chat/:assignmentId  — send a message
app.post(
  "/api/followup-chat/:assignmentId",
  authMiddleware,
  async (req, res) => {
    try {
      const { message } = req.body;
      if (!message?.trim())
        return res.status(400).json({ error: "Message required" });
      const assignment = await Assignment.findById(req.params.assignmentId);
      if (!assignment)
        return res.status(404).json({ error: "Assignment not found" });

      // Resolve sender's Member record for consistent ID tracking
      const senderMember = await Member.findOne({
        phoneNumber: req.user.phoneNumber,
      });
      const senderId = senderMember?._id || req.user._id;
      const senderName = req.user.fullName;

      // Determine direction by matching sender name to assignment roles
      // This handles all cases: member, steward, leader, group-leader
      const isSenderTheMember = assignment.memberName === senderName;
      const senderRole = isSenderTheMember
        ? senderMember?.membershipStatus || "Member"
        : senderMember?.membershipStatus || req.user.role;

      let toMemberId, toName;
      if (isSenderTheMember) {
        // The person being followed up is sending → reply to their leader/steward
        toMemberId = assignment.assignedTo;
        toName = assignment.assignedToName;
      } else {
        // The leader/steward is sending → directed at the assigned member
        toMemberId = assignment.member;
        toName = assignment.memberName;
      }

      const msg = new FollowUpChat({
        assignmentId: req.params.assignmentId,
        fromMemberId: senderId,
        fromName: senderName,
        fromRole: senderRole,
        toMemberId,
        toName,
        message: message.trim(),
        readBy: [senderId], // sender has already read it
      });
      await msg.save();
      res.status(201).json(msg);
    } catch (e) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// PUT /api/followup-chat/:assignmentId/read  — mark all messages in thread as read
app.put(
  "/api/followup-chat/:assignmentId/read",
  authMiddleware,
  async (req, res) => {
    try {
      const member = await Member.findOne({
        phoneNumber: req.user.phoneNumber,
      });
      const memberId = member?._id;
      const userId = req.user._id;
      // Push both IDs to readBy to handle all possible stored ID variants
      const idsToAdd = [userId];
      if (memberId && memberId.toString() !== userId.toString()) {
        idsToAdd.push(memberId);
      }
      await FollowUpChat.updateMany(
        { assignmentId: req.params.assignmentId },
        { $addToSet: { readBy: { $each: idsToAdd } } },
      );
      res.json({ ok: true });
    } catch (e) {
      res.status(500).json({ error: "Server error" });
    }
  },
);

// GET /api/followup-chat/unread-count  — total unread messages across all threads for current user
app.get("/api/followup-chat/unread/count", authMiddleware, async (req, res) => {
  try {
    const member = await Member.findOne({ phoneNumber: req.user.phoneNumber });
    const memberId = member?._id;
    const userId = req.user._id;
    const userName = req.user.fullName;

    // Count messages unread by this user: match by toMemberId (both IDs) OR by toName
    const idFilter = [];
    if (memberId) idFilter.push(memberId);
    if (userId) idFilter.push(userId);

    const count = await FollowUpChat.countDocuments({
      $or: [
        { toMemberId: { $in: idFilter }, readBy: { $nin: idFilter } },
        { toName: userName, fromName: { $ne: userName } },
      ],
    });

    // Deduplicate: subtract messages already read by any of our IDs
    // (The simple count above may overcount — use a safer aggregate)
    const allUnread = await FollowUpChat.find({
      $or: [
        { toMemberId: { $in: idFilter } },
        { toName: userName, fromName: { $ne: userName } },
      ],
    }).lean();

    const actualUnread = allUnread.filter((m) => {
      const readByStrs = (m.readBy || []).map((id) => id.toString());
      return (
        !readByStrs.includes(memberId?.toString()) &&
        !readByStrs.includes(userId?.toString())
      );
    }).length;

    res.json({ count: actualUnread });
  } catch (e) {
    res.status(500).json({ error: "Server error" });
  }
});

// ═══════════════════════════════════════════════════════════════
// COMPREHENSIVE REPORT ENDPOINT
// GET /api/comprehensive-report?branch=...&quarter=Q1|Q2|Q3|Q4|all&year=2024
// ═══════════════════════════════════════════════════════════════
app.get(
  "/api/comprehensive-report",
  authMiddleware,
  roleMiddleware(
    "Head Shepherd",
    "Branch Head Shepherd",
    "System Admin",
    "CBS Coordinator",
    "Evangelism Coordinator",
  ),
  async (req, res) => {
    try {
      const { branch, quarter } = req.query;
      // Coordinators are locked to their activity type
      let forcedType = null;
      if (req.user.role === "CBS Coordinator") forcedType = "cbs";
      else if (req.user.role === "Evangelism Coordinator")
        forcedType = "evangelism";
      const typeFilter =
        forcedType ||
        (req.query.type &&
        ["fellowship", "cbs", "evangelism"].includes(req.query.type)
          ? req.query.type
          : null);
      // Support year param so past years can be reviewed; default to current year
      const year = parseInt(req.query.year, 10) || new Date().getFullYear();

      // ── Quarter date range ──
      const qDefs = {
        Q1: {
          start: new Date(year, 0, 1),
          end: new Date(year, 3, 0, 23, 59, 59, 999),
          label: `Q1 ${year} (Jan – Mar)`,
        },
        Q2: {
          start: new Date(year, 3, 1),
          end: new Date(year, 6, 0, 23, 59, 59, 999),
          label: `Q2 ${year} (Apr – Jun)`,
        },
        Q3: {
          start: new Date(year, 6, 1),
          end: new Date(year, 9, 0, 23, 59, 59, 999),
          label: `Q3 ${year} (Jul – Sep)`,
        },
        Q4: {
          start: new Date(year, 9, 1),
          end: new Date(year + 1, 0, 0, 23, 59, 59, 999),
          label: `Q4 ${year} (Oct – Dec)`,
        },
        all: {
          start: new Date(year, 0, 1),
          end: new Date(year, 11, 31, 23, 59, 59, 999),
          label: `All Quarters ${year}`,
        },
      };
      let dateFilter = {};
      let quarterLabel = `All Quarters ${year}`;
      // When a specific year is selected, always scope to that year
      if (quarter && quarter !== "all" && qDefs[quarter]) {
        dateFilter.date = {
          $gte: qDefs[quarter].start,
          $lte: qDefs[quarter].end,
        };
        quarterLabel = qDefs[quarter].label;
      } else {
        // Scope to the selected year for both all-quarters and year-only views
        dateFilter.date = {
          $gte: qDefs.all.start,
          $lte: qDefs.all.end,
        };
        quarterLabel = qDefs.all.label;
      }

      // ── Branch scope ──
      const targetBranch = branch && branch !== "all" ? branch : null;
      let branchGroupNames = [];
      if (targetBranch) {
        branchGroupNames = await Group.distinct("name", {
          branch: targetBranch,
        });
      }

      // ── Fetch attendance records ──
      const baseQuery = { ...dateFilter };
      if (targetBranch) {
        baseQuery.$or = [
          { branch: targetBranch },
          { group: { $in: branchGroupNames } },
        ];
      }
      const allAtt = await Attendance.find(baseQuery).lean();

      const byType = {
        fellowship: allAtt.filter((a) => a.type === "fellowship"),
        cbs: allAtt.filter((a) => a.type === "cbs"),
        evangelism: allAtt.filter((a) => a.type === "evangelism"),
      };
      // Coordinator / explicit type filter — only return that activity stream
      if (typeFilter) {
        byType.fellowship =
          typeFilter === "fellowship" ? byType.fellowship : [];
        byType.cbs = typeFilter === "cbs" ? byType.cbs : [];
        byType.evangelism =
          typeFilter === "evangelism" ? byType.evangelism : [];
      }

      // Attendance percentage to one decimal; 0 when nothing was recorded.
      const pct = (present, total) =>
        total > 0 ? parseFloat(((present / total) * 100).toFixed(1)) : 0;

      // Fellowship: only the first 12 weeks of each quarter count toward
      // percentages / performance. Counts still use every week (13 / 52).
      flagCountedFellowshipSessions(byType.fellowship);
      byType.cbs.forEach((x) => (x._counted = true));
      byType.evangelism.forEach((x) => (x._counted = true));

      // Build per-member stats from a set of sessions
      // memberBranch enrichment: each session carries branch + group so we can attach it
      const buildMemberStats = (sessions) => {
        const map = {};
        sessions.forEach((s) => {
          (s.records || []).forEach((r) => {
            const key = r.memberId?.toString() || r.memberName;
            if (!key) return;
            if (!map[key]) {
              map[key] = {
                id: key,
                name: r.memberName,
                present: 0,
                absent: 0,
                cPresent: 0, // first 12 weeks only (ranking)
                cAbsent: 0,
                group: s.group || null,
                branch: s.branch || null,
              };
            }
            r.status === "present" ? map[key].present++ : map[key].absent++;
            if (s._counted !== false)
              r.status === "present" ? map[key].cPresent++ : map[key].cAbsent++;
          });
        });
        return Object.values(map);
      };

      // Build per-group attendance stats from sessions
      const buildGroupStats = (sessions) => {
        const map = {};
        sessions.forEach((s) => {
          const g = s.group || "__unassigned__";
          if (!map[g])
            map[g] = { present: 0, total: 0, cPresent: 0, cTotal: 0 };
          (s.records || []).forEach((r) => {
            map[g].total++;
            if (r.status === "present") map[g].present++;
            if (s._counted !== false) {
              map[g].cTotal++;
              if (r.status === "present") map[g].cPresent++;
            }
          });
        });
        return map;
      };

      // Pick ALL winners (ties allowed): zero-absent first, else fewest absent
      // Returns an array of winners (could be multiple on tie)
      const findBestMembers = (sessions) => {
        const members = buildMemberStats(sessions).filter(
          (m) => m.cPresent > 0,
        );
        if (!members.length) return [];
        const perfect = members.filter((m) => m.cAbsent === 0);
        if (perfect.length) {
          const maxPresent = Math.max(...perfect.map((m) => m.cPresent));
          return perfect
            .filter((m) => m.cPresent === maxPresent)
            .map((m) => ({ ...m, perfect: true }));
        }
        const minAbsent = Math.min(...members.map((m) => m.cAbsent));
        const nearPerfect = members.filter((m) => m.cAbsent === minAbsent);
        const maxPresent = Math.max(...nearPerfect.map((m) => m.cPresent));
        return nearPerfect
          .filter((m) => m.cPresent === maxPresent)
          .map((m) => ({ ...m, perfect: false }));
      };

      // ── Group stats per activity type ──
      const fGS = buildGroupStats(byType.fellowship);
      const cGS = buildGroupStats(byType.cbs);
      const eGS = buildGroupStats(byType.evangelism);
      const allGroupNames = new Set([
        ...Object.keys(fGS),
        ...Object.keys(cGS),
        ...Object.keys(eGS),
      ]);
      allGroupNames.delete("__unassigned__");

      // Full group leaderboard with composite + per-type pcts
      const groupLeaderboard = [];
      allGroupNames.forEach((g) => {
        const f = fGS[g] || { present: 0, total: 0, cPresent: 0, cTotal: 0 };
        const c = cGS[g] || { present: 0, total: 0, cPresent: 0, cTotal: 0 };
        const e = eGS[g] || { present: 0, total: 0, cPresent: 0, cTotal: 0 };
        const fP = pct(f.cPresent, f.cTotal);
        const cP = pct(c.cPresent, c.cTotal);
        const eP = pct(e.cPresent, e.cTotal);
        const activeSections =
          (f.total > 0 ? 1 : 0) + (c.total > 0 ? 1 : 0) + (e.total > 0 ? 1 : 0);
        if (!activeSections) return;
        // Simple average: (Fellowship% + CBS% + Evangelism%) / 3
        // A coordinator's report covers one activity only, so that activity's
        // percentage IS the score (not diluted by two empty activities).
        const composite = forcedType
          ? { fellowship: fP, cbs: cP, evangelism: eP }[forcedType]
          : parseFloat(((fP + cP + eP) / 3).toFixed(1));
        groupLeaderboard.push({
          name: g,
          composite,
          fellowship: { ...f, pct: fP },
          cbs: { ...c, pct: cP },
          evangelism: { ...e, pct: eP },
        });
      });
      groupLeaderboard.sort((a, b) => b.composite - a.composite);

      // ── 1. Best Group/s (overall composite) — supports ties ──
      const bestGroups = (() => {
        if (!groupLeaderboard.length) return [];
        const topScore = groupLeaderboard[0].composite;
        return groupLeaderboard.filter((g) => g.composite === topScore);
      })();

      // ── 1a. Best Group/s by Fellowship only ──
      const fellowshipGroupBoard = [...groupLeaderboard]
        .filter((g) => g.fellowship.total > 0)
        .sort((a, b) => b.fellowship.pct - a.fellowship.pct);
      const bestFellowshipGroups = (() => {
        if (!fellowshipGroupBoard.length) return [];
        const top = fellowshipGroupBoard[0].fellowship.pct;
        return fellowshipGroupBoard.filter((g) => g.fellowship.pct === top);
      })();

      // ── 1b. Best Group/s by CBS only ──
      const cbsGroupBoard = [...groupLeaderboard]
        .filter((g) => g.cbs.total > 0)
        .sort((a, b) => b.cbs.pct - a.cbs.pct);
      const bestCBSGroups = (() => {
        if (!cbsGroupBoard.length) return [];
        const top = cbsGroupBoard[0].cbs.pct;
        return cbsGroupBoard.filter((g) => g.cbs.pct === top);
      })();

      // ── 1c. Best Group/s by Evangelism only ──
      const evangelismGroupBoard = [...groupLeaderboard]
        .filter((g) => g.evangelism.total > 0)
        .sort((a, b) => b.evangelism.pct - a.evangelism.pct);
      const bestEvangelismGroups = (() => {
        if (!evangelismGroupBoard.length) return [];
        const top = evangelismGroupBoard[0].evangelism.pct;
        return evangelismGroupBoard.filter((g) => g.evangelism.pct === top);
      })();

      // ── 2–4. Best individual member/s per activity (multi-winner, cross-group) ──
      const bestFellowshipMembers = findBestMembers(byType.fellowship);
      const bestCBSMembers = findBestMembers(byType.cbs);
      const bestEvangelismMembers = findBestMembers(byType.evangelism);

      // ── 5. Best Overall Member/s (no absences across all three combined) ──
      const allSessions = [
        ...byType.fellowship,
        ...byType.cbs,
        ...byType.evangelism,
      ];
      const bestOverallMembers = findBestMembers(allSessions);

      // ── 6. Best Group Leader/s (own attendance + group performance) ──
      const leaderQuery = { role: "Group Leader" };
      if (targetBranch) leaderQuery.branch = targetBranch;
      const leaders = await User.find(leaderQuery).lean();
      const leaderLeaderboard = [];

      for (const leader of leaders) {
        const leaderMember = await Member.findOne({
          phoneNumber: leader.phoneNumber,
        }).lean();
        let ownPresent = 0,
          ownTotal = 0,
          ownCPresent = 0,
          ownCTotal = 0;
        if (leaderMember) {
          allSessions.forEach((s) => {
            const r = (s.records || []).find(
              (rec) => rec.memberId?.toString() === leaderMember._id.toString(),
            );
            if (r) {
              ownTotal++;
              if (r.status === "present") ownPresent++;
              if (s._counted !== false) {
                ownCTotal++;
                if (r.status === "present") ownCPresent++;
              }
            }
          });
        }
        const g = leader.group;
        let groupComposite = 0;
        if (g) {
          const gf = fGS[g] || { present: 0, total: 0, cPresent: 0, cTotal: 0 };
          const gc = cGS[g] || { present: 0, total: 0, cPresent: 0, cTotal: 0 };
          const ge = eGS[g] || { present: 0, total: 0, cPresent: 0, cTotal: 0 };
          // Simple average: (Fellowship% + CBS% + Evangelism%) / 3
          groupComposite = forcedType
            ? {
                fellowship: pct(gf.cPresent, gf.cTotal),
                cbs: pct(gc.cPresent, gc.cTotal),
                evangelism: pct(ge.cPresent, ge.cTotal),
              }[forcedType]
            : parseFloat(
                (
                  (pct(gf.cPresent, gf.cTotal) +
                    pct(gc.cPresent, gc.cTotal) +
                    pct(ge.cPresent, ge.cTotal)) /
                  3
                ).toFixed(1),
              );
        }
        const ownPct = pct(ownCPresent, ownCTotal); // first 12 weeks
        // Leader score: average of own attendance % and group composite %
        const composite = parseFloat(
          (ownCTotal > 0
            ? (ownPct + groupComposite) / 2
            : groupComposite
          ).toFixed(1),
        );
        leaderLeaderboard.push({
          name: leader.fullName,
          group: g,
          ownPct,
          ownPresent,
          ownTotal,
          ownCountedPresent: ownCPresent,
          ownCountedTotal: ownCTotal,
          groupPct: groupComposite,
          composite,
        });
      }
      leaderLeaderboard.sort((a, b) => b.composite - a.composite);

      // Multi-winner leaders
      const bestLeaders = (() => {
        if (!leaderLeaderboard.length) return [];
        const topScore = leaderLeaderboard[0].composite;
        return leaderLeaderboard.filter((l) => l.composite === topScore);
      })();

      // ── 7. Best CBS Location/s ──
      const cbsLocMap = {};
      byType.cbs.forEach((s) => {
        const loc = s.cbsLocation || "__none__";
        if (loc === "__none__") return;
        if (!cbsLocMap[loc])
          cbsLocMap[loc] = { present: 0, total: 0, sessions: 0 };
        cbsLocMap[loc].sessions++;
        (s.records || []).forEach((r) => {
          cbsLocMap[loc].total++;
          if (r.status === "present") cbsLocMap[loc].present++;
        });
      });
      const cbsLocLeaderboard = Object.entries(cbsLocMap)
        .map(([name, s]) => ({ name, ...s, pct: pct(s.present, s.total) }))
        .sort((a, b) => b.pct - a.pct);

      const bestCBSLocations = (() => {
        if (!cbsLocLeaderboard.length) return [];
        const topPct = cbsLocLeaderboard[0].pct;
        return cbsLocLeaderboard.filter((l) => l.pct === topPct);
      })();

      res.json({
        branch: targetBranch || "All Branches",
        quarter: quarter || "all",
        quarterLabel,
        generatedAt: new Date().toISOString(),
        stats: {
          totalFellowshipSessions: byType.fellowship.length,
          totalCBSSessions: byType.cbs.length,
          totalEvangelismSessions: byType.evangelism.length,
          totalSessions: allAtt.length,
          // counts use every week; percentages use the first 12 per quarter
          percentageWeeksPerQuarter: SESSIONS_PER_QUARTER,
        },
        // Group awards
        bestGroups, // overall composite
        bestFellowshipGroups, // fellowship only
        bestCBSGroups, // cbs only
        bestEvangelismGroups, // evangelism only
        groupLeaderboard: groupLeaderboard.slice(0, 10),
        fellowshipGroupBoard: fellowshipGroupBoard.slice(0, 10),
        cbsGroupBoard: cbsGroupBoard.slice(0, 10),
        evangelismGroupBoard: evangelismGroupBoard.slice(0, 10),
        // Member awards (arrays — ties supported, cross-group)
        bestFellowshipMembers,
        bestCBSMembers,
        bestEvangelismMembers,
        bestOverallMembers,
        // Leader awards (arrays — ties supported)
        bestLeaders,
        leaderLeaderboard: leaderLeaderboard.slice(0, 10),
        // CBS Location awards (arrays — ties supported)
        bestCBSLocations,
        cbsLocLeaderboard: cbsLocLeaderboard.slice(0, 10),
      });
    } catch (err) {
      console.error("Comprehensive report error:", err);
      res.status(500).json({ error: err.message || "Server error" });
    }
  },
);

// Always return JSON for upload/parser errors. Express otherwise emits an HTML error page,
// which makes frontend response.json() fail with: Unexpected token '<'.
app.use((err, req, res, next) => {
  if (err instanceof multer.MulterError) {
    const isExcel = err.field === "excelFile";
    const message =
      err.code === "LIMIT_FILE_SIZE"
        ? isExcel
          ? "File is too large. Please upload an Excel file smaller than 15 MB."
          : "Image is too large. Please choose an image smaller than 15 MB."
        : err.message || "Upload failed";
    return res.status(400).json({ error: message });
  }
  if (err) {
    console.error("Unhandled request error:", err);
    return res
      .status(err.statusCode || 500)
      .json({ error: err.message || "Server error" });
  }
  next();
});

const PORT = process.env.PORT || 5000;
const httpServer = app.listen(PORT, "0.0.0.0", () => {
  perf.setPort(PORT);
  console.log(`\n🚀 MOR System Backend Server v2.0`);
  console.log(`📡 Running on http://0.0.0.0:${PORT}`);
  console.log(`🔗 API: https://rpa-youth.onrender.com/api`);

  // Keep-alive: prevents Render free tier from spinning down
  setInterval(
    () => {
      fetch("https://rpa-youth.onrender.com/api/health").catch(() => {});
    },
    14 * 60 * 1000,
  );
});
// Render's proxy keeps connections open ~60s+. Node's 5s default closed them first,
// forcing a new TCP+TLS handshake (and sometimes a 502) on many requests.
httpServer.keepAliveTimeout = 65 * 1000;
httpServer.headersTimeout = 66 * 1000;

module.exports = app;
