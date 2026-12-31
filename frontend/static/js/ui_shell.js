/**
 * Vanilla UI shell behaviors:
 * - Mobile navbar collapse toggle ([data-nav-toggle]) with Escape close
 * - Dismissible alert buttons ([data-alert-dismiss])
 * - Native popover="hint" / interestfor metric toggletip progressive enhancement
 *   with aria-expanded synchronization, popover="hint" -> "auto" downgrade when
 *   hint is unsupported, hover/focus preview when interestfor is unsupported,
 *   and a lightweight non-popover fallback.
 */
(() => {
    "use strict";

    const escapeId = (value) => {
        if (typeof CSS !== "undefined" && typeof CSS.escape === "function") {
            return CSS.escape(value);
        }
        return String(value).replace(/([^\w-])/g, "\\$1");
    };

    const initNavbarToggles = () => {
        const toggles = document.querySelectorAll("[data-nav-toggle]");
        if (!toggles.length) return;

        const bindings = [];
        toggles.forEach((button) => {
            const targetId = button.getAttribute("data-nav-toggle");
            if (!targetId) return;
            const target = document.getElementById(targetId);
            if (!target) return;

            bindings.push({ button, target });

            button.addEventListener("click", () => {
                const isOpen = target.classList.toggle("show");
                button.setAttribute("aria-expanded", String(isOpen));
            });
        });

        if (!bindings.length) return;

        document.addEventListener("keydown", (event) => {
            if (event.key !== "Escape") return;
            bindings.forEach(({ button, target }) => {
                if (!target.classList.contains("show")) return;
                const focusInside = target.contains(document.activeElement);
                target.classList.remove("show");
                button.setAttribute("aria-expanded", "false");
                if (focusInside) {
                    button.focus();
                }
            });
        });
    };

    const initAlertDismiss = () => {
        document.addEventListener("click", (event) => {
            const btn = event.target instanceof Element
                ? event.target.closest("[data-alert-dismiss]")
                : null;
            if (!btn) return;
            const alertEl = btn.closest(".alert");
            if (alertEl) {
                alertEl.remove();
            }
        });
    };

    const initMetricToggletips = () => {
        const triggers = Array.from(
            document.querySelectorAll("[interestfor], [popovertarget]")
        ).filter((el) => {
            const id = el.getAttribute("popovertarget") || el.getAttribute("interestfor");
            const tip = id ? document.getElementById(id) : null;
            return Boolean(tip && tip.hasAttribute("popover"));
        });

        if (!triggers.length) return;

        const supportsPopover =
            typeof HTMLElement !== "undefined" &&
            Object.hasOwn(HTMLElement.prototype, "popover");
        const supportsInterest =
            typeof HTMLButtonElement !== "undefined" &&
            "interestForElement" in HTMLButtonElement.prototype;

        const tipMap = new Map();
        triggers.forEach((trigger) => {
            const id = trigger.getAttribute("popovertarget") || trigger.getAttribute("interestfor");
            const tip = id ? document.getElementById(id) : null;
            if (!tip) return;
            if (!tip.hasAttribute("role")) {
                tip.setAttribute("role", "tooltip");
            }
            if (trigger.hasAttribute("popovertarget") && !trigger.hasAttribute("aria-expanded")) {
                trigger.setAttribute("aria-expanded", "false");
            }
            tipMap.set(trigger, tip);
        });

        const getTriggersForTip = (tip) => {
            if (!tip.id) return [];
            const escaped = escapeId(tip.id);
            return Array.from(
                document.querySelectorAll(`[popovertarget="${escaped}"], [interestfor="${escaped}"]`)
            );
        };

        const syncExpanded = (tip, isOpen) => {
            getTriggersForTip(tip).forEach((trigger) => {
                if (trigger.hasAttribute("popovertarget")) {
                    trigger.setAttribute("aria-expanded", String(isOpen));
                }
            });
        };

        const hideTimers = new WeakMap();
        const interestOpen = new WeakSet();

        const clearHideTimer = (tip) => {
            const timerId = hideTimers.get(tip);
            if (timerId !== undefined) {
                window.clearTimeout(timerId);
                hideTimers.delete(tip);
            }
        };

        if (supportsPopover) {
            // Downgrade popover="hint" to popover="auto" in beforetoggle when hint is
            // unsupported, so click-opened toggletips still light-dismiss instead of
            // falling back to popover="manual".
            const probe = document.createElement("div");
            probe.setAttribute("popover", "hint");
            if (probe.popover !== "hint") {
                document.addEventListener(
                    "beforetoggle",
                    (event) => {
                        const target = event.target;
                        if (!(target instanceof HTMLElement) || !target.id) return;
                        const isHintToggletip =
                            target.getAttribute("popover") === "hint" &&
                            Boolean(
                                document.querySelector(`[popovertarget="${escapeId(target.id)}"]`)
                            );
                        if (event.newState === "open" && isHintToggletip) {
                            target.setAttribute("popover", "auto");
                        }
                    },
                    true
                );
            }

            // Capture toggle events (toggle does not bubble) to keep aria-expanded in sync.
            document.addEventListener(
                "toggle",
                (event) => {
                    const target = event.target;
                    if (!(target instanceof HTMLElement) || !target.id || !target.hasAttribute("popover")) return;
                    const isOpen = event.newState === "open";
                    syncExpanded(target, isOpen);
                    if (!isOpen) {
                        clearHideTimer(target);
                        interestOpen.delete(target);
                    }
                },
                true
            );

            // Lightweight hover/focus preview when native interestfor is unavailable.
            if (!supportsInterest) {
                const isPopoverOpen = (tip) => {
                    try {
                        return tip.matches(":popover-open");
                    } catch (_) {
                        return false;
                    }
                };

                const showNativePopover = (tip, trigger) => {
                    try {
                        tip.showPopover({ source: trigger });
                    } catch (_) {
                        try {
                            tip.showPopover();
                        } catch (__) {
                            // Ignore if already open or disconnected.
                        }
                    }
                };

                const hideNativePopover = (tip) => {
                    if (!isPopoverOpen(tip)) return;
                    try {
                        tip.hidePopover();
                    } catch (_) {
                        // Ignore if already closed.
                    }
                };

                const scheduleNativeHide = (tip, trigger) => {
                    clearHideTimer(tip);
                    const timerId = window.setTimeout(() => {
                        hideTimers.delete(tip);
                        if (!interestOpen.has(tip)) return;
                        if (document.activeElement === trigger) return;
                        if (trigger.matches(":hover") || tip.matches(":hover")) return;
                        hideNativePopover(tip);
                    }, 150);
                    hideTimers.set(tip, timerId);
                };

                tipMap.forEach((tip, trigger) => {
                    if (!trigger.hasAttribute("interestfor")) return;

                    const showFromInterest = () => {
                        clearHideTimer(tip);
                        if (!isPopoverOpen(tip)) {
                            interestOpen.add(tip);
                            showNativePopover(tip, trigger);
                        }
                    };

                    trigger.addEventListener("pointerenter", (event) => {
                        if (event.pointerType === "touch") return;
                        showFromInterest();
                    });
                    trigger.addEventListener("pointerleave", (event) => {
                        if (event.pointerType === "touch") return;
                        if (interestOpen.has(tip)) {
                            scheduleNativeHide(tip, trigger);
                        }
                    });
                    trigger.addEventListener("focus", () => {
                        showFromInterest();
                    });
                    trigger.addEventListener("blur", () => {
                        if (interestOpen.has(tip)) {
                            scheduleNativeHide(tip, trigger);
                        }
                    });
                    trigger.addEventListener("click", () => {
                        // Clicking pins an interest-previewed toggletip open until light-dismiss.
                        clearHideTimer(tip);
                        interestOpen.delete(tip);
                    });
                    tip.addEventListener("pointerenter", () => {
                        clearHideTimer(tip);
                    });
                    tip.addEventListener("pointerleave", () => {
                        if (interestOpen.has(tip)) {
                            scheduleNativeHide(tip, trigger);
                        }
                    });
                });
            }
            return;
        }

        // Lightweight fallback when native HTMLElement.prototype.popover is missing.
        const uniqueTips = Array.from(new Set(tipMap.values()));

        const closeFallback = (tip) => {
            clearHideTimer(tip);
            interestOpen.delete(tip);
            tip.hidden = true;
            tip.classList.remove("is-open");
            syncExpanded(tip, false);
        };

        const closeAllFallback = (exceptTip = null) => {
            uniqueTips.forEach((tip) => {
                if (tip !== exceptTip && tip.classList.contains("is-open")) {
                    closeFallback(tip);
                }
            });
        };

        const openFallback = (tip, viaInterest) => {
            closeAllFallback(tip);
            clearHideTimer(tip);
            if (viaInterest) {
                interestOpen.add(tip);
            } else {
                interestOpen.delete(tip);
            }
            tip.hidden = false;
            tip.classList.add("is-open");
            syncExpanded(tip, true);
        };

        const scheduleFallbackHide = (tip, trigger) => {
            clearHideTimer(tip);
            const timerId = window.setTimeout(() => {
                hideTimers.delete(tip);
                if (!interestOpen.has(tip)) return;
                if (document.activeElement === trigger) return;
                if (trigger.matches(":hover") || tip.matches(":hover")) return;
                closeFallback(tip);
            }, 150);
            hideTimers.set(tip, timerId);
        };

        uniqueTips.forEach((tip) => {
            tip.hidden = true;
            tip.classList.remove("is-open");
        });

        tipMap.forEach((tip, trigger) => {
            trigger.addEventListener("click", (event) => {
                event.stopPropagation();
                if (tip.classList.contains("is-open")) {
                    if (interestOpen.has(tip)) {
                        // Pin open on click after hover preview.
                        clearHideTimer(tip);
                        interestOpen.delete(tip);
                    } else {
                        closeFallback(tip);
                    }
                } else {
                    openFallback(tip, false);
                }
            });

            if (trigger.hasAttribute("interestfor")) {
                trigger.addEventListener("pointerenter", (event) => {
                    if (event.pointerType === "touch") return;
                    if (!tip.classList.contains("is-open")) {
                        openFallback(tip, true);
                    } else {
                        clearHideTimer(tip);
                    }
                });
                trigger.addEventListener("pointerleave", (event) => {
                    if (event.pointerType === "touch") return;
                    if (interestOpen.has(tip)) {
                        scheduleFallbackHide(tip, trigger);
                    }
                });
                trigger.addEventListener("focus", () => {
                    if (!tip.classList.contains("is-open")) {
                        openFallback(tip, true);
                    }
                });
                trigger.addEventListener("blur", () => {
                    if (interestOpen.has(tip)) {
                        scheduleFallbackHide(tip, trigger);
                    }
                });
                tip.addEventListener("pointerenter", () => {
                    clearHideTimer(tip);
                });
                tip.addEventListener("pointerleave", () => {
                    if (interestOpen.has(tip)) {
                        scheduleFallbackHide(tip, trigger);
                    }
                });
            }
        });

        document.addEventListener("keydown", (event) => {
            if (event.key === "Escape") {
                closeAllFallback();
            }
        });

        document.addEventListener("click", (event) => {
            const target = event.target instanceof Node ? event.target : null;
            if (!target) return;
            uniqueTips.forEach((tip) => {
                if (!tip.classList.contains("is-open")) return;
                if (tip.contains(target)) return;
                const clickedTrigger = getTriggersForTip(tip).some((tr) => tr.contains(target));
                if (!clickedTrigger) {
                    closeFallback(tip);
                }
            });
        });
    };

    const init = () => {
        initNavbarToggles();
        initAlertDismiss();
        initMetricToggletips();
    };

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", init, { once: true });
    } else {
        init();
    }
})();
