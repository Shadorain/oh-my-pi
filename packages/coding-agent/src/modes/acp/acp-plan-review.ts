import type {
	PlanReviewChoice,
	PlanReviewOption,
	PlanReviewRequestedEvent,
	SessionModeState,
} from "../../extensibility/extensions/types";

export const PLAN_KEEP_CONTEXT_DISABLE_THRESHOLD_PERCENT = 95;

const PLAN_REVIEW_OPTIONS: PlanReviewOption[] = [
	{ id: "execute", label: "Approve and execute", disabled: false },
	{ id: "compact", label: "Approve and compact context", disabled: false },
	{ id: "keep", label: "Approve and keep context", disabled: false },
	{ id: "refine", label: "Refine plan", disabled: false },
	{ id: "save", label: "Save", disabled: false },
];

export type AcpPlanReviewDecision = {
	choice: PlanReviewChoice;
	feedback?: string;
	role?: string;
	by: "local" | "extension";
};

/**
 * One open ACP plan review. Save does not close it. An approval whose plan file
 * changed since the review opened is refused and the review stays held.
 */
export class AcpPlanReview {
	readonly reviewId = crypto.randomUUID();
	readonly requested: PlanReviewRequestedEvent;
	#wait = Promise.withResolvers<AcpPlanReviewDecision | "dismissed">();

	get closed(): boolean {
		return this.#closed;
	}
	#closed = false;

	constructor(
		event: Omit<PlanReviewRequestedEvent, "reviewId" | "type" | "options"> & { options?: PlanReviewOption[] },
	) {
		this.requested = {
			type: "plan_review_requested",
			reviewId: this.reviewId,
			options: event.options ?? PLAN_REVIEW_OPTIONS,
			sessionId: event.sessionId,
			title: event.title,
			planFilePath: event.planFilePath,
			planContent: event.planContent,
			...(event.tiers ? { tiers: event.tiers } : {}),
		};
	}

	wait(): Promise<AcpPlanReviewDecision | "dismissed"> {
		return this.#wait.promise;
	}

	/**
	 * Apply a choice. Returns false when the review is gone, the choice is
	 * disabled, refine has no feedback, an approval names an unknown role, or
	 * the plan file no longer matches the snapshot.
	 */
	resolve(
		choice: PlanReviewChoice,
		input: { feedback?: string; role?: string } | undefined,
		currentContent: string | null,
		by: "local" | "extension",
	): boolean {
		if (this.#closed) return false;
		const option = this.requested.options.find(candidate => candidate.id === choice);
		if (!option || option.disabled) return false;
		if (choice === "refine" && !input?.feedback?.trim()) return false;
		if (choice !== "execute" && choice !== "compact" && choice !== "keep" && input?.role) return false;
		if ((choice === "execute" || choice === "compact" || choice === "keep") && input?.role) {
			const tier = this.requested.tiers?.find(candidate => candidate.role === input.role);
			if (!tier) return false;
		}
		if (choice === "execute" || choice === "compact" || choice === "keep") {
			if (currentContent === null || currentContent !== this.requested.planContent) return false;
		}
		if (choice === "save") return true;
		this.#closed = true;
		this.#wait.resolve({
			choice,
			...(input?.feedback !== undefined ? { feedback: input.feedback } : {}),
			...(input?.role !== undefined ? { role: input.role } : {}),
			by,
		});
		return true;
	}

	dismiss(): void {
		if (this.#closed) return;
		this.#closed = true;
		this.#wait.resolve("dismissed");
	}
}

export function acpSessionModeState(plan: { enabled: boolean; planFilePath?: string } | undefined): SessionModeState {
	return {
		plan: plan?.enabled
			? { status: "active", ...(plan.planFilePath ? { planFilePath: plan.planFilePath } : {}) }
			: { status: "inactive" },
		vibe: { status: "inactive" },
		goal: { status: "inactive" },
		loop: { status: "inactive" },
	};
}

export function planReviewChoices(): PlanReviewChoice[] {
	return ["execute", "compact", "keep", "refine", "save"];
}
