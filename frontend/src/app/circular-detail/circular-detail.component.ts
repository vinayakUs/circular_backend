import { Component, OnInit } from '@angular/core';
import { CommonModule, DatePipe } from '@angular/common';
import { ActivatedRoute, Router, RouterLink, RouterModule } from '@angular/router';
import { DomSanitizer, SafeHtml } from '@angular/platform-browser';
import { marked } from 'marked';
import { CircularsApiService, Circular, Signatory, Expert } from '../services/circulars-api.service';
import { ExpertModalComponent } from '../expert-modal/expert-modal.component';
import { AuthService } from '../services/auth.service';
import { normalizeSource } from '../util/source.util';
import { CircularReferenceGraphComponent } from '../circular-reference-graph/circular-reference-graph.component';

interface ActionItem {
  id: string;
  action_item: string;
  circular_id: string;
  deadline: string | null;
  days_until_deadline: number | null;
  relative_deadline: string | null;
  created_at: string;
  updated_at: string;
}


@Component({
  selector: 'app-circular-detail',
  standalone: true,
  imports: [CommonModule, DatePipe, ExpertModalComponent, RouterModule, RouterLink, CircularReferenceGraphComponent],
  templateUrl: './circular-detail.component.html',
  styleUrl: './circular-detail.component.css'
})
export class CircularDetailComponent implements OnInit {

  circular: Circular | null = null;
  loading = true;
  circularError: 'connection' | 'not_found' | null = null;
  actionItems: ActionItem[] = [];
  actionItemsLoading = false;
  actionItemsError: 'connection' | 'not_found' | null = null;

  summary: string | null = null;
  summaryLoading = false;
  showExpertModal = false;
  signatories: Signatory[] = [];
  signatoriesLoading = false;
  experts: Expert[] = [];
  expertsLoading = false;
  constructor(
    private sanitizer: DomSanitizer,
    private route: ActivatedRoute,
    private api: CircularsApiService,
    private auth: AuthService,
    private router: Router,
  ) {}

  get isLoggedIn(): boolean {
    return this.auth.isAuthenticated();
  }

  ngOnInit() {
    this.route.paramMap.subscribe((params) => {
      const id = params.get('id');
      if (!id) return;

      // Reset state when navigating to a different circular so the UI
      // doesn't briefly show stale data from the previous visit.
      this.circular = null;
      this.loading = true;
      this.circularError = null;
      this.summary = null;
      this.experts = [];
      this.signatories = [];
      this.actionItems = [];

      this.api.getCircularRecord(id).subscribe({
        next: (data) => {
          this.circular = data;
          this.circular.normalizedSource = normalizeSource(this.circular.source);
          this.loading = false;
          this.fetchActionItems(id);
          this.fetchSummary(id);
          this.fetchSignatories(id);
          this.fetchExperts(id);
        },
        error: (err) => {
          this.loading = false;
          this.circularError = err?.status === 0 ? 'connection' : 'not_found';
        }
      });
    });
  }

  private fetchSignatories(circularId: string) {
    this.signatoriesLoading = true;
    this.api.getSignatories(circularId).subscribe({
      next: (data) => {
        this.signatories = data.signatories;
        this.signatoriesLoading = false;
      },
      error: () => {
        this.signatories = [];
        this.signatoriesLoading = false;
      }
    });
  }

  private fetchExperts(circularId: string) {
    this.expertsLoading = true;
    this.api.getExperts(circularId).subscribe({
      next: (data) => {
        this.experts = data.experts;
        this.expertsLoading = false;
      },
      error: () => {
        this.experts = [];
        this.expertsLoading = false;
      }
    });
  }

  private fetchSummary(circularId: string) {
    this.summaryLoading = true;
    this.api.getSummary(circularId).subscribe({
      next: (data) => {
        this.summary = data.summary;
        this.summaryLoading = false;
      },
      error: () => {
        this.summary = null;
        this.summaryLoading = false;
      }
    });
  }

  formatDate(iso: string | null | undefined): string {
    if (!iso) return '';
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return '';
    return date.toLocaleDateString('en-US', {
      day: 'numeric',
      month: 'short',
      year: 'numeric',
    });
  }

  parseMarkdown(text: string | null): SafeHtml {
    if (!text) return '';
    return this.sanitizer.bypassSecurityTrustHtml(marked.parse(text) as string);
  }

  summaryCopied = false;
  private summaryCopiedResetTimer: ReturnType<typeof setTimeout> | null = null;

  async copySummary(): Promise<void> {
    const text = this.summary ?? '';
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      this.markSummaryCopied();
    } catch {
      // navigator.clipboard is undefined outside a secure context (plain
      // http), so fall back to a detached textarea.
      const scratch = document.createElement('textarea');
      scratch.value = text;
      scratch.style.position = 'fixed';
      scratch.style.opacity = '0';
      document.body.appendChild(scratch);
      scratch.select();
      try {
        document.execCommand('copy');
        this.markSummaryCopied();
      } finally {
        scratch.remove();
      }
    }
  }

  private markSummaryCopied(): void {
    this.summaryCopied = true;
    if (this.summaryCopiedResetTimer) clearTimeout(this.summaryCopiedResetTimer);
    this.summaryCopiedResetTimer = setTimeout(() => {
      this.summaryCopiedResetTimer = null;
      this.summaryCopied = false;
    }, 2000);
  }

  private fetchActionItems(circularId: string) {
    this.actionItemsLoading = true;
    this.actionItemsError = null;
    this.api.getActionItems(circularId).subscribe({
      next: (data) => {
        this.actionItems = data.action_items;
        this.actionItemsLoading = false;
      },
      error: (err) => {
        this.actionItems = [];
        this.actionItemsLoading = false;
        this.actionItemsError = err?.status === 0 ? 'connection' : 'not_found';
      }
    });
  }

  openReferencedCircular(id: string): void {
    void this.router.navigate(['/circular', id]);
  }

  openCircular() {
    if (!this.circular?.id) return;

    const url = `/api/circulars/${this.circular.id}/content`;
    console.log('[view-circular] opening', url);
    window.open(url, '_blank');
  }

  openExpertModal() {
    this.showExpertModal = true;
  }

  closeExpertModal() {
    this.showExpertModal = false;
  }

  getDeadlineText(deadline: string): string {
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    const deadlineDate = new Date(deadline);
    deadlineDate.setHours(0, 0, 0, 0);
    const diffMs = deadlineDate.getTime() - today.getTime();
    const diffDays = Math.ceil(diffMs / (1000 * 60 * 60 * 24));

    if (diffDays < 0) {
      return `${Math.abs(diffDays)} days overdue`;
    } else if (diffDays === 0) {
      return 'Due today';
    } else if (diffDays === 1) {
      return 'Due tomorrow';
    } else if (diffDays <= 7) {
      return `Due in ${diffDays} days`;
    } else if (diffDays <= 30) {
      const weeks = Math.floor(diffDays / 7);
      return weeks === 1 ? 'Due in 1 week' : `Due in ${weeks} weeks`;
    } else {
      return `Due in ${Math.floor(diffDays / 30)} months`;
    }
  }

  /** Map backend-provided days_until_deadline to a CSS class for color-coding. */
  getRelativeClass(days: number | null): string {
    if (days === null) return '';
    if (days < 0) return 'overdue';
    if (days <= 7) return 'due-soon';
    return 'future';
  }
}
 
