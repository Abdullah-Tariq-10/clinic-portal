/* ==========================================================================
   Community Clinic Triage Portal — app.js (patient client)
   Vanilla JS, no build step, no dependencies. Written conservatively
   (no optional chaining / nullish coalescing) for older Android WebViews
   still common on budget 3G handsets.
   ========================================================================== */

(function () {
  "use strict";

  var els = {
    liveIndicator: document.getElementById("live-indicator"),
    liveIndicatorText: document.getElementById("live-indicator-text"),
    closedBanner: document.getElementById("closed-banner"),
    closedTitle: document.getElementById("closed-title"),
    closedMessage: document.getElementById("closed-message"),
    loadingState: document.getElementById("loading-state"),
    errorState: document.getElementById("error-state"),
    emptyState: document.getElementById("empty-state"),
    doctorList: document.getElementById("doctor-list"),
    queueView: document.getElementById("queue-view"),
    ticketView: document.getElementById("ticket-view"),
    ticketNumber: document.getElementById("ticket-number"),
    ticketDoctor: document.getElementById("ticket-doctor"),
    ticketWait: document.getElementById("ticket-wait"),
    ticketCancelLink: document.getElementById("ticket-cancel-link"),
    backToQueue: document.getElementById("back-to-queue"),
    retryBtn: document.getElementById("retry-btn"),
    toast: document.getElementById("toast"),
  };

  var CLOSED_POLL_INTERVAL_MS = 3 * 60 * 1000; // 3 min — clinic closed, save resources
  var eventSource = null;
  var pollTimer = null;
  var hasReceivedFirstMessage = false;
  var bookingInFlight = false;

  // ------------------------------------------------------------------
  // Rendering
  // ------------------------------------------------------------------

  function formatWait(wait, isDelayed) {
    if (wait.state === "no_wait") {
      return { number: "0", label: isDelayed ? "min wait (running behind)" : "min wait — walk right in" };
    }
    if (wait.state === "estimated") {
      return { number: String(wait.minutes), label: "min estimated wait" };
    }
    return { number: "—", label: "not bookable right now" };
  }

  function statusLabel(status) {
    if (status === "available") return "Available";
    if (status === "delayed") return "Delayed";
    if (status === "full") return "Full";
    if (status === "paused") return "Walk-ins paused";
    return status;
  }

  function renderClosedBanner(clinic) {
    if (clinic.status !== "closed") {
      els.closedBanner.hidden = true;
      return;
    }
    els.closedBanner.hidden = false;
    if (clinic.reason === "manual") {
      els.closedTitle.textContent = "Clinic is closed";
      els.closedMessage.textContent = clinic.override_reason
        ? clinic.override_reason
        : "The clinic has been closed by staff. Please check back later.";
    } else {
      els.closedTitle.textContent = "Clinic is closed for the day";
      if (clinic.reopen_at) {
        var reopen = new Date(clinic.reopen_at);
        var timeStr = reopen.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
        var dayStr = reopen.toLocaleDateString([], { weekday: "long" });
        els.closedMessage.textContent = "Opens " + dayStr + " at " + timeStr + ". Booking is disabled until then.";
      } else {
        els.closedMessage.textContent = "Hours: " + clinic.open_time + " – " + clinic.close_time + ".";
      }
    }
  }

  function doctorCard(doctor, clinicOpen) {
    var wait = formatWait(doctor.wait_estimate, doctor.status === "delayed");
    var card = document.createElement("article");
    card.className = "doctor-card";

    var top = document.createElement("div");
    top.className = "doctor-card-top";

    var name = document.createElement("div");
    name.className = "doctor-name";
    name.textContent = doctor.name;

    var badge = document.createElement("span");
    badge.className = "status-badge " + doctor.status;
    badge.textContent = statusLabel(doctor.status);

    top.appendChild(name);
    top.appendChild(badge);
    card.appendChild(top);

    var waitRow = document.createElement("div");
    waitRow.className = "wait-row" + (doctor.wait_estimate.state === "no_wait" ? " no-wait" : "");
    var waitNum = document.createElement("span");
    waitNum.className = "wait-number";
    waitNum.textContent = wait.number;
    var waitLabel = document.createElement("span");
    waitLabel.className = "wait-label";
    waitLabel.textContent = wait.label;
    waitRow.appendChild(waitNum);
    waitRow.appendChild(waitLabel);
    card.appendChild(waitRow);

    var btn = document.createElement("button");
    btn.className = "btn btn-primary";
    var canBook = clinicOpen && doctor.bookable && !bookingInFlight;
    btn.disabled = !canBook;
    btn.textContent = doctor.bookable
      ? "Book with " + doctor.name.split(" ")[0]
      : (doctor.status === "full" ? "List full" : doctor.status === "paused" ? "Walk-ins paused" : "Not available");
    btn.addEventListener("click", function () {
      bookDoctor(doctor.id, doctor.name);
    });
    card.appendChild(btn);

    return card;
  }

  function renderDoctors(doctors, clinicOpen) {
    els.doctorList.innerHTML = "";
    if (doctors.length === 0) {
      els.emptyState.hidden = false;
      els.doctorList.hidden = true;
      return;
    }
    els.emptyState.hidden = true;
    els.doctorList.hidden = false;
    doctors.forEach(function (doctor) {
      els.doctorList.appendChild(doctorCard(doctor, clinicOpen));
    });
  }

  function render(state) {
    hasReceivedFirstMessage = true;
    els.loadingState.hidden = true;
    els.errorState.hidden = true;

    renderClosedBanner(state.clinic);
    renderDoctors(state.doctors, state.clinic.status === "open");

    if (state.clinic.status === "closed") {
      stopSSE();
      startPolling();
    }
  }

  function setLiveIndicator(mode) {
    els.liveIndicator.className = "live-dot" + (mode === "offline" ? " is-offline" : mode === "connecting" ? " is-connecting" : "");
    els.liveIndicatorText.textContent =
      mode === "open" ? "Live" : mode === "connecting" ? "Connecting…" : "Reconnecting…";
  }

  function showToast(message) {
    els.toast.textContent = message;
    els.toast.classList.add("visible");
    setTimeout(function () {
      els.toast.classList.remove("visible");
    }, 3200);
  }

  // ------------------------------------------------------------------
  // SSE connection management
  // ------------------------------------------------------------------

  function startSSE() {
    if (eventSource) return;
    setLiveIndicator("connecting");
    eventSource = new EventSource("/sse/stream");

    eventSource.onopen = function () {
      setLiveIndicator("open");
    };

    eventSource.onmessage = function (evt) {
      setLiveIndicator("open");
      try {
        var state = JSON.parse(evt.data);
        render(state);
      } catch (e) {
        // malformed payload — ignore this tick, next SSE push will recover
      }
    };

    eventSource.onerror = function () {
      if (hasReceivedFirstMessage) {
        setLiveIndicator("offline");
        els.errorState.hidden = false; // stale data stays visible below this
      } else {
        setLiveIndicator("connecting");
      }
      // EventSource retries automatically; nothing else to do here.
    };
  }

  function stopSSE() {
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
  }

  function startPolling() {
    if (pollTimer) return;
    pollTimer = setInterval(pollOnce, CLOSED_POLL_INTERVAL_MS);
  }

  function stopPolling() {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function pollOnce() {
    fetch("/api/state")
      .then(function (r) { return r.json(); })
      .then(function (state) {
        if (state.clinic.status === "open") {
          stopPolling();
          startSSE();
        } else {
          render(state);
        }
      })
      .catch(function () {
        // silent — will retry on next interval tick
      });
  }

  // ------------------------------------------------------------------
  // Booking flow — one tap on a doctor's card books the next open slot
  // ------------------------------------------------------------------

  function bookDoctor(doctorId, doctorName) {
    if (bookingInFlight) return;
    bookingInFlight = true;

    fetch("/api/book", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ doctor_id: doctorId }),
    })
      .then(function (r) {
        return r.json().then(function (data) { return { ok: r.ok, data: data }; });
      })
      .then(function (result) {
        bookingInFlight = false;
        if (!result.ok) {
          showToast(result.data.detail || "Could not book that slot. Please try another doctor.");
          return;
        }
        showTicket(result.data);
      })
      .catch(function () {
        bookingInFlight = false;
        showToast("Connection issue — please try again.");
      });
  }

  function showTicket(booking) {
    els.ticketNumber.textContent = "#" + booking.slot_number;
    els.ticketDoctor.textContent = booking.doctor_name;
    var wait = formatWait(booking.wait_estimate, false);
    els.ticketWait.textContent =
      booking.wait_estimate.state === "no_wait"
        ? "No one ahead of you — head to reception now."
        : "About " + wait.number + " " + wait.label + ".";
    els.ticketCancelLink.href = booking.cancel_url;

    els.queueView.hidden = true;
    els.ticketView.hidden = false;
    window.scrollTo(0, 0);
  }

  els.backToQueue.addEventListener("click", function () {
    els.ticketView.hidden = true;
    els.queueView.hidden = false;
  });

  els.retryBtn.addEventListener("click", function () {
    els.errorState.hidden = true;
    stopSSE();
    startSSE();
  });

  // ------------------------------------------------------------------
  // Boot
  // ------------------------------------------------------------------

  startSSE();
})();
