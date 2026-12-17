import { Component, computed, inject, input, output, signal } from '@angular/core';
import { Router } from '@angular/router';
import { SearchHistoryService } from '../services/search-history.service';

@Component({
  selector: 'app-circular-search',
  standalone: true,
  templateUrl: './circular-search.component.html',
  styleUrl: './circular-search.component.css',
})
export class CircularSearchComponent {
  readonly compact = input(false);
  readonly searched = output<void>();
  readonly history = inject(SearchHistoryService);
  private readonly router = inject(Router);
  readonly query = signal('');
  open = false;

  readonly matches = computed(() => {
    const term = this.query().trim().toLowerCase();
    return this.history.recent().filter(item => item.toLowerCase().includes(term));
  });

  submit(value: string): void {
    const q = value.trim();
    if (!q) return;
    this.open = false;
    this.history.record(q);
    this.searched.emit();
    this.router.navigate(['/ai-search'], { queryParams: { q } });
  }

  onFocusOut(event: FocusEvent): void {
    if (!(event.currentTarget as HTMLElement).contains(event.relatedTarget as Node | null)) {
      this.open = false;
    }
  }
}
