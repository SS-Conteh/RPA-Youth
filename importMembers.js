/**
 * importMembers.js — bulk member import from Excel / CSV
 *
 * Design goals
 *  1. Understand real-world sheets (attendance registers with status section
 *     rows like "Leaders / Consistent / Inconsistent", merged month headers,
 *     formula columns, several sheets, blank spacer rows …) as well as a clean
 *     "Full Name | Phone | Status | Group | Gender | CBS Location" table.
 *  2. NEVER drop a person only because the phone number is blank.  Members
 *     without a phone get a unique placeholder (NOPHONE-XXXXXX) and are flagged
 *     so the real number can be added later (re-importing the sheet with the
 *     number filled in will update the placeholder automatically).
 *  3. One parser shared by "preview" and "import" so the preview is exactly
 *     what gets imported.
 *  4. Fast: all lookups and inserts are bulk operations (no per-row queries).
 */

const XLSX = require("xlsx");

const VALID_STATUSES = [
  "First Timer",
  "Inconsistent",
  "Semi-Consistent",
  "Consistent",
  "Intense Leader",
  "Leader",
];

const PLACEHOLDER_PREFIX = "NOPHONE-";

// ─────────────────────────── text helpers ───────────────────────────
const norm = (s) =>
  String(s == null ? "" : s)
    .replace(/ /g, " ")
    .trim()
    .toLowerCase()
    .replace(/[\s_\-.:]+/g, " ")
    .trim();

const nameKey = (s) =>
  String(s == null ? "" : s)
    .replace(/ /g, " ")
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ")
    .trim();

function cellToString(v) {
  if (v == null) return "";
  if (typeof v === "number") {
    // Avoid 3.3230039e7 style output for big integers
    return Number.isFinite(v) ? v.toLocaleString("fullwide", { useGrouping: false, maximumFractionDigits: 0 }) : "";
  }
  if (v instanceof Date) return "";
  return String(v).replace(/ /g, " ").trim();
}

function cleanName(raw) {
  let s = cellToString(raw).replace(/\s+/g, " ").trim();
  s = s.replace(/^[\s,.;:*#\-–—]+|[\s,;:*#\-–—]+$/g, "").trim();
  // Capitalise words that were typed completely in lower case ("Princess kamara")
  s = s
    .split(" ")
    .map((w) => (w && w === w.toLowerCase() && /^\p{L}/u.test(w) ? w[0].toUpperCase() + w.slice(1) : w))
    .join(" ");
  return s;
}

// ─────────────────────────── phone helpers ───────────────────────────
/**
 * Returns { phone, invalid }.
 *  - Excel drops the leading zero of numeric phone cells (033230039 → 33230039);
 *    Sierra Leone numbers are 9 digits with the leading 0 (8 without) so we restore it.
 *  - +232 / 232 / 00232 prefixes are converted to the local 0XXXXXXXX form.
 *  - If a cell holds several numbers ("076111111 / 088222222") the first is used.
 */
function normalizePhone(raw) {
  let s = cellToString(raw);
  if (!s) return { phone: "", invalid: false };
  if (/^[=#]/.test(s)) return { phone: "", invalid: false }; // formula / error cell
  // first number if several
  s = s.split(/[\/,;|\n]|\s{2,}|\s+or\s+|\s+and\s+/i)[0].trim();
  const hadPlus = s.startsWith("+");
  let d = s.replace(/\D/g, "");
  if (!d) return { phone: "", invalid: /[a-z0-9]/i.test(s) };
  if (d.startsWith("00")) d = d.slice(2);
  if (d.startsWith("232") && d.length >= 11) d = "0" + d.slice(3);
  else if (!d.startsWith("0") && d.length === 8) d = "0" + d;
  if (d.length < 7 || d.length > 15) return { phone: "", invalid: true };
  if (hadPlus && !d.startsWith("0")) d = "+" + d;
  return { phone: d, invalid: false };
}

const isPlaceholderPhone = (p) => String(p || "").startsWith(PLACEHOLDER_PREFIX);

let _phSeq = 0;
function makePlaceholderPhone() {
  _phSeq = (_phSeq + 1) % 1296;
  const rand = Math.random().toString(36).slice(2, 6).toUpperCase();
  return (
    PLACEHOLDER_PREFIX +
    Date.now().toString(36).toUpperCase().slice(-5) +
    _phSeq.toString(36).toUpperCase().padStart(2, "0") +
    rand
  );
}

// ─────────────────────────── header / status vocab ───────────────────────────
const FIELD_ALIASES = {
  fullName: [
    "full name", "fullname", "name", "names", "member", "members", "member name",
    "name of member", "participant", "participants", "student", "students", "person",
  ],
  phone: [
    "phone", "phone number", "phonenumber", "phone no", "phone no.", "phone #", "phone#",
    "mobile", "mobile number", "mobile no", "contact", "contacts", "contact number",
    "contact no", "tel", "telephone", "whatsapp", "whatsapp number", "number", "cell number",
  ],
  membershipStatus: [
    "membership status", "member status", "status", "level", "category", "membership",
  ],
  group: ["group", "group name", "groupname", "cell group", "fellowship group"],
  gender: ["gender", "sex"],
  cbsLocation: ["cbs location", "cbslocation", "cbs", "cbs loc", "location", "cbs venue"],
};

const STATUS_MAP = {
  leader: "Leader",
  leaders: "Leader",
  intense: "Intense Leader",
  "intense leader": "Intense Leader",
  "intense leaders": "Intense Leader",
  consistent: "Consistent",
  "semi consistent": "Semi-Consistent",
  semiconsistent: "Semi-Consistent",
  "semi consistents": "Semi-Consistent",
  inconsistent: "Inconsistent",
  "first timer": "First Timer",
  "first timers": "First Timer",
  "first time": "First Timer",
  "new member": "First Timer",
  "new members": "First Timer",
};

const normaliseStatus = (raw) => STATUS_MAP[norm(raw)] || "";

const normaliseGender = (raw) => {
  const g = norm(raw);
  if (!g) return "";
  if (["m", "male", "man", "boy", "brother"].includes(g)) return "Male";
  if (["f", "female", "woman", "girl", "sister"].includes(g)) return "Female";
  return cellToString(raw);
};

// words that mark total / summary rows rather than people
const SUMMARY_RE = /^(total|totals|grand total|sub ?total|sum|average|avg|count|present|absent|attendance|quarter|qtr|week|month|comments?|remarks?|notes?)\b/i;

// ─────────────────────────── sheet parsing ───────────────────────────
function findHeader(aoa) {
  const limit = Math.min(aoa.length, 40);
  for (let i = 0; i < limit; i++) {
    const row = aoa[i] || [];
    const map = {};
    row.forEach((cell, ci) => {
      const n = norm(cell);
      if (!n) return;
      for (const [field, aliases] of Object.entries(FIELD_ALIASES)) {
        if (map[field] === undefined && aliases.includes(n)) {
          map[field] = ci;
          break;
        }
      }
    });
    if (map.fullName !== undefined) return { index: i, map };
  }
  return null;
}

function parseSheet(ws, sheetName) {
  const aoa = XLSX.utils.sheet_to_json(ws, { header: 1, defval: null, raw: true, blankrows: true });
  const warnings = [];
  let header = findHeader(aoa);
  let startRow;
  let map;
  if (header) {
    map = header.map;
    startRow = header.index + 1;
  } else {
    // No recognisable header: assume column A = name, column B = phone
    map = { fullName: 0, phone: 1 };
    startRow = 0;
    warnings.push(`Sheet "${sheetName}": no header row found — assumed column A = name, column B = phone`);
  }

  // Make sure the same column is never claimed by two fields
  const used = new Set();
  for (const f of Object.keys(map)) {
    if (used.has(map[f])) delete map[f];
    else used.add(map[f]);
  }

  const rows = [];
  let currentStatus = "";
  for (let ri = startRow; ri < aoa.length; ri++) {
    const r = aoa[ri] || [];
    const get = (f) => (map[f] === undefined ? "" : cellToString(r[map[f]]));

    const rawName = get("fullName");
    if (!rawName) continue;
    if (/^[=#]/.test(rawName)) continue; // formula / error

    const phoneRaw = get("phone");
    const explicitStatus = get("membershipStatus");

    // Section-label row e.g. "Leaders", "Consistent", "First timers": no phone/other data
    const asStatus = normaliseStatus(rawName);
    const hasOther = ["phone", "group", "gender", "cbsLocation"].some((f) => get(f));
    if (asStatus && !hasOther) {
      currentStatus = asStatus;
      continue;
    }
    // repeated header rows / totals
    if (FIELD_ALIASES.fullName.includes(norm(rawName))) continue;
    if (SUMMARY_RE.test(rawName.trim()) && !phoneRaw) continue;
    if (/^[\d\s.,%\-+]+$/.test(rawName)) continue; // numbers only (e.g. totals)

    const name = cleanName(rawName);
    if (name.length < 2) continue;

    const { phone, invalid } = normalizePhone(phoneRaw);
    const status = normaliseStatus(explicitStatus) || (VALID_STATUSES.includes(explicitStatus) ? explicitStatus : "") || currentStatus || "First Timer";

    rows.push({
      row: ri + 1, // Excel row number
      sheet: sheetName,
      fullName: name,
      phone,
      invalidPhone: invalid ? phoneRaw : "",
      membershipStatus: status,
      group: get("group"),
      gender: normaliseGender(get("gender")),
      cbsLocation: get("cbsLocation"),
    });
  }
  return { rows, warnings, headerFound: !!header };
}

/**
 * Parse a workbook buffer. Every sheet is examined; sheets that look like
 * summaries (no name column or no people) are ignored. Rows from all usable
 * sheets are returned, in sheet order.
 */
function parseMemberWorkbook(buffer, { fileName = "" } = {}) {
  let wb;
  try {
    wb = XLSX.read(buffer, { type: "buffer", cellDates: false, cellText: false });
  } catch (e) {
    throw new Error("Could not read the file. Make sure it is a valid .xlsx, .xls or .csv file.");
  }
  if (!wb.SheetNames.length) throw new Error("The workbook has no sheets.");

  const warnings = [];
  const all = [];
  const usedSheets = [];
  for (const name of wb.SheetNames) {
    const ws = wb.Sheets[name];
    if (!ws || !ws["!ref"]) continue;
    const res = parseSheet(ws, name);
    // a sheet without a header row only counts if it is the only sheet
    if (!res.headerFound && wb.SheetNames.length > 1) continue;
    if (!res.rows.length) continue;
    usedSheets.push(name);
    all.push(...res.rows);
    warnings.push(...res.warnings);
  }
  if (!all.length) {
    throw new Error(
      "No members found. Put member names in a column headed \"Name\" (or \"Members\" / \"Full Name\") and phone numbers in a column headed \"Phone\" (or \"Contact\").",
    );
  }
  return { rows: all, sheets: usedSheets, warnings };
}

// ─────────────────────────── planning ───────────────────────────
/**
 * Decide, for every parsed row, whether it will be created, will update an
 * existing placeholder-phone member, or be skipped (and why).
 *
 * ctx = { Member, User, user (req.user), targetGroup, allowDuplicateNames }
 */
async function planImport(parsedRows, ctx) {
  const { Member, User, user } = ctx;
  const isGL = user.role === "Group Head Leader";
  const leaderBranch = user.branch || "RPA Head Quarter";
  const defaultGroup = isGL ? user.group : ctx.targetGroup || user.group || null;

  const plan = parsedRows.map((r) => ({
    ...r,
    group: isGL ? user.group || null : r.group || defaultGroup || null,
    branch: leaderBranch,
    action: "create",
    reason: "",
    phoneMissing: !r.phone,
    updateMemberId: null,
  }));

  // 1) existing phones (one query each for Members / Users)
  const phones = [...new Set(plan.map((p) => p.phone).filter(Boolean))];
  const [uPh, mPh] = phones.length
    ? await Promise.all([
        User.distinct("phoneNumber", { phoneNumber: { $in: phones } }),
        Member.distinct("phoneNumber", { phoneNumber: { $in: phones } }),
      ])
    : [[], []];
  const phoneTaken = new Set([...uPh, ...mPh]);

  // 2) existing members of the groups involved → by-name lookup (re-import safety)
  const groups = [...new Set(plan.map((p) => p.group).filter(Boolean))];
  const existing = groups.length
    ? await Member.find({ group: { $in: groups } }, { fullName: 1, phoneNumber: 1, group: 1 }).lean()
    : [];
  const existingByName = new Map(); // `${group}|${nameKey}` → [{_id, phoneNumber}]
  for (const m of existing) {
    const k = `${m.group}|${nameKey(m.fullName)}`;
    if (!existingByName.has(k)) existingByName.set(k, []);
    existingByName.get(k).push(m);
  }

  const seenPhone = new Map(); // phone → first row
  const seenName = new Map(); // `${group}|${nameKey}` → first row
  const claimedExisting = new Set(); // existing member ids already matched by a row

  for (const p of plan) {
    const nk = `${p.group || ""}|${nameKey(p.fullName)}`;

    // duplicate phone inside the file
    if (p.phone && seenPhone.has(p.phone)) {
      p.action = "skip";
      p.reason = `Same phone as row ${seenPhone.get(p.phone)}`;
      continue;
    }
    // duplicate name inside the file
    if (!ctx.allowDuplicateNames && seenName.has(nk)) {
      p.action = "skip";
      p.reason = `Name already listed at row ${seenName.get(nk)} (repeated name)`;
      continue;
    }

    if (p.phone && phoneTaken.has(p.phone)) {
      p.action = "skip";
      p.reason = "Phone already registered";
      seenPhone.set(p.phone, p.row);
      if (!seenName.has(nk)) seenName.set(nk, p.row);
      continue;
    }

    const same = (existingByName.get(`${p.group}|${nameKey(p.fullName)}`) || []).filter(
      (m) => !claimedExisting.has(String(m._id)),
    );
    if (same.length) {
      const placeholder = same.find((m) => isPlaceholderPhone(m.phoneNumber));
      if (p.phone && placeholder) {
        // The sheet now has the number for someone imported earlier without one
        p.action = "update";
        p.updateMemberId = placeholder._id;
        p.oldPhone = placeholder.phoneNumber;
        p.reason = "Adds phone number to existing member";
        claimedExisting.add(String(placeholder._id));
      } else if (!ctx.allowDuplicateNames) {
        p.action = "skip";
        p.reason = "Member with this name already exists in the group";
        claimedExisting.add(String(same[0]._id));
      }
    }

    // remember this row (whether created, updated or skipped as already-existing)
    // so later repeats of the same name / phone in the file are recognised
    if (p.phone && !seenPhone.has(p.phone)) seenPhone.set(p.phone, p.row);
    if (!seenName.has(nk)) seenName.set(nk, p.row);
  }
  return plan;
}

const summarisePlan = (plan) => ({
  total: plan.length,
  willAdd: plan.filter((p) => p.action === "create").length,
  willUpdate: plan.filter((p) => p.action === "update").length,
  willSkip: plan.filter((p) => p.action === "skip").length,
  withoutPhone: plan.filter((p) => p.action === "create" && p.phoneMissing).length,
});

// ─────────────────────────── commit ───────────────────────────
function chunk(arr, n) {
  const out = [];
  for (let i = 0; i < arr.length; i += n) out.push(arr.slice(i, i + n));
  return out;
}

/**
 * Execute a plan produced by planImport.
 * deps = { Member, User, Group, bcrypt, user, defaultPassword }
 * Returns { added, updated, failed: [{row,name,phone,reason}], newMembers: [..] }
 */
async function commitPlan(plan, deps) {
  const { Member, User, Group, bcrypt, user } = deps;
  const hashed = await bcrypt.hash(deps.defaultPassword || "member123", 10);
  const now = new Date();
  const failed = [];

  // ---- updates (placeholder → real phone) ----
  let updated = 0;
  for (const p of plan.filter((x) => x.action === "update")) {
    try {
      const upd = { phoneNumber: p.phone, phoneMissing: false, updatedAt: now };
      if (p.membershipStatus) upd.membershipStatus = p.membershipStatus;
      await Member.updateOne({ _id: p.updateMemberId }, { $set: upd });
      await User.updateOne(
        { phoneNumber: p.oldPhone },
        { $set: { phoneNumber: p.phone, membershipStatus: p.membershipStatus } },
      );
      updated++;
    } catch (e) {
      failed.push({ row: p.row, name: p.fullName, phone: p.phone, reason: "Could not update: " + e.message });
    }
  }

  // ---- creations ----
  const toCreate = plan.filter((x) => x.action === "create");
  for (const p of toCreate) p.finalPhone = p.phone || makePlaceholderPhone();

  const common = (p) => ({
    fullName: p.fullName,
    phoneNumber: p.finalPhone,
    branch: p.branch,
    group: p.group || null,
    gender: p.gender || undefined,
    cbsLocation: p.cbsLocation || undefined,
    membershipStatus: VALID_STATUSES.includes(p.membershipStatus) ? p.membershipStatus : "First Timer",
    approvalStatus: "approved",
    approvedBy: user._id,
    approvedAt: now,
  });

  const created = [];
  for (const part of chunk(toCreate, 200)) {
    const phonesInPart = part.map((p) => p.finalPhone);

    // 1. login accounts
    try {
      await User.insertMany(
        part.map((p) => ({ ...common(p), password: hashed, role: "Member", createdAt: now })),
        { ordered: false },
      );
    } catch (e) {
      /* partial failures are detected below by re-reading what exists */
    }
    const usersNow = new Set(await User.distinct("phoneNumber", { phoneNumber: { $in: phonesInPart } }));

    // 2. member records (only for phones that now have a user account)
    const withUser = part.filter((p) => usersNow.has(p.finalPhone));
    for (const p of part) {
      if (!usersNow.has(p.finalPhone))
        failed.push({ row: p.row, name: p.fullName, phone: p.phone, reason: "Could not create login account" });
    }
    try {
      await Member.insertMany(
        withUser.map((p) => ({
          ...common(p),
          phoneMissing: !p.phone,
          addedBy: user._id,
          addedByName: user.fullName,
          createdAt: now,
          updatedAt: now,
        })),
        { ordered: false },
      );
    } catch (e) {
      /* handled below */
    }
    const membersNow = new Set(await Member.distinct("phoneNumber", { phoneNumber: { $in: withUser.map((p) => p.finalPhone) } }));
    const orphanPhones = [];
    for (const p of withUser) {
      if (membersNow.has(p.finalPhone)) created.push(p);
      else {
        orphanPhones.push(p.finalPhone);
        failed.push({ row: p.row, name: p.fullName, phone: p.phone, reason: "Could not save member record" });
      }
    }
    // roll back login accounts we created that have no member record
    if (orphanPhones.length) await User.deleteMany({ phoneNumber: { $in: orphanPhones }, role: "Member", createdAt: now });
  }

  // ---- group counters (one write per group) ----
  const perGroup = {};
  for (const p of created) if (p.group) perGroup[p.group] = (perGroup[p.group] || 0) + 1;
  await Promise.all(
    Object.entries(perGroup).map(([name, inc]) => Group.findOneAndUpdate({ name }, { $inc: { memberCount: inc } })),
  );

  return { added: created.length, updated, failed, created };
}

// ─────────────────────────── template ───────────────────────────
function buildTemplateBuffer() {
  const rows = [
    ["Full Name", "Phone", "Membership Status", "Gender", "CBS Location"],
    ["Mary Kamara", "076123456", "Consistent", "Female", ""],
    ["John Sesay", "", "First Timer", "Male", ""],
  ];
  const ws = XLSX.utils.aoa_to_sheet(rows);
  ws["!cols"] = [{ wch: 28 }, { wch: 16 }, { wch: 20 }, { wch: 10 }, { wch: 18 }];
  // Force phone column to text so Excel keeps the leading zero
  for (let r = 1; r < 200; r++) {
    const addr = XLSX.utils.encode_cell({ r, c: 1 });
    if (!ws[addr]) ws[addr] = { t: "s", v: "" };
    ws[addr].z = "@";
  }
  ws["!ref"] = "A1:E200";
  const notes = XLSX.utils.aoa_to_sheet([
    ["How to use this template"],
    ["1. Fill one member per row on the 'Members' sheet. Only Full Name is required."],
    ["2. Phone is optional. Members without a phone are still imported and can be given a number later."],
    ["3. Membership Status: Leader, Intense Leader, Consistent, Semi-Consistent, Inconsistent, First Timer (default First Timer)."],
    ["4. Your own attendance register also works: names under section rows such as 'Leaders', 'Consistent', 'First timers' take that status."],
  ]);
  notes["!cols"] = [{ wch: 110 }];
  const wb = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(wb, ws, "Members");
  XLSX.utils.book_append_sheet(wb, notes, "Instructions");
  return XLSX.write(wb, { type: "buffer", bookType: "xlsx" });
}

module.exports = {
  VALID_STATUSES,
  PLACEHOLDER_PREFIX,
  normalizePhone,
  isPlaceholderPhone,
  parseMemberWorkbook,
  planImport,
  summarisePlan,
  commitPlan,
  buildTemplateBuffer,
};
