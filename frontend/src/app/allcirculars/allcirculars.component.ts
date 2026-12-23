import { Component, DestroyRef, inject, OnInit, HostListener } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormControl, FormsModule, ReactiveFormsModule } from '@angular/forms';
import { CircularsApiService, CircularListItem, SearchScope, SearchSort } from '../services/circulars-api.service';
import { CircularfilterstateService } from '../services/circularfilterstate.service';
import { Router, RouterModule } from '@angular/router';
import { finalize, Subscription } from 'rxjs';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { ExchangeSource, normalizeSource } from '../util/source.util';

@Component({
  selector: 'app-allcirculars',
  imports: [CommonModule, FormsModule, ReactiveFormsModule, RouterModule],
  templateUrl: './allcirculars.component.html',
  styleUrl: './allcirculars.component.css',
  standalone: true
})
export class AllCircularsComponent implements OnInit {

  private apiService = inject(CircularsApiService);
  state = inject(CircularfilterstateService);
  private router = inject(Router);
  private circularsRequest?: Subscription;
  private signatoriesRequest?: Subscription;

  loading = true;
  errorMessage = '';
  showSignatoryDropdown = false;
  showDepartmentDropdown = false;
  showApplicabilityDropdown = false;
  showMoreFilters = false;
  showCustomDateRange = false;
  draftFromDate = '';
  draftToDate = '';
  private calendarStartSelection = '';
  selectedDatePreset = '';
  calendarMonth = new Date(new Date().getFullYear(), new Date().getMonth(), 1);
  readonly calendarWeekdays = ['Su', 'Mo', 'Tu', 'We', 'Th', 'Fr', 'Sa'];
  readonly calendarMonths = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  signatoryOptions: string[] = [];
  signatoryQuery = '';
  departmentOptions: string[] = [];
  readonly exchanges = [ExchangeSource.SEBI, ExchangeSource.NSE, ExchangeSource.MASTER];
  readonly sourceLabel = normalizeSource;
  readonly applicabilityOptions = [
    { label: 'Any', value: null },
    { label: 'Yes', value: true },
    { label: 'No', value: false }
  ];

  get applicabilityLabel(): string {
    return this.applicabilityOptions.find(option => option.value === this.state.filters.applicable_to_nse)?.label ?? 'Any';
  }

  private readonly destroyRef = inject(DestroyRef);
  readonly searchControl = new FormControl('', { nonNullable: true });
  readonly scopes: { value: SearchScope; label: string }[] = [
    { value: 'all', label: 'All' },
    { value: 'title', label: 'Title' },
    { value: 'content', label: 'Content' },
    { value: 'reference', label: 'Circular no.' }
  ];
  scope: SearchScope = 'all';
  exactPhrase = false;
  searchTooShort = false;
  private submittedSearchOptions: { scope: SearchScope; matchMode: 'keyword' | 'phrase' } = {
    scope: 'all',
    matchMode: 'keyword'
  };
  search = '';
  searchSort: SearchSort = 'score';
  circulars: CircularListItem[] = [];
  total = 0;

  readonly recentDatePresets = [
    { value: '1d', label: '1D' },
    { value: '1w', label: '1W' },
    { value: '1m', label: '1M' },
    { value: '3m', label: '3M' },
    { value: '6m', label: '6M' }
  ];

  get datePresets(): Array<{ value: string; label: string }> {
    const year = new Date().getFullYear();
    return [
      ...this.recentDatePresets,
      { value: 'cy', label: String(year) },
      { value: 'cy-1', label: String(year - 1) },
      { value: 'cy-2', label: String(year - 2) }
    ];
  }

  pagination = {
    limit: 10,
    offset: 0
  };
  pageInput = '';

  get currentPage(): number {
    if (this.total <= 0) return 1;
    return Math.floor(this.pagination.offset / this.pagination.limit) + 1;
  }

  get totalPages(): number {
    if (this.total <= 0) return 1;
    return Math.max(1, Math.ceil(this.total / this.pagination.limit));
  }

  get canGoPrev(): boolean {
    return this.pagination.offset > 0;
  }

  get canGoNext(): boolean {
    return this.pagination.offset + this.pagination.limit < this.total;
  }

  ngOnInit(): void {
    if (this.state.filters.source === ExchangeSource.ALL) {
      this.state.filters.source = ExchangeSource.SEBI;
      this.state.filters.department = '';
      this.state.filters.signatory = [];
    }
    this.showCustomDateRange = false;
    this.selectedDatePreset = this.matchingDatePreset();
    if (this.isCustomDateSelected) {
      const start = this.parseCalendarDate(this.state.filters.from_date);
      if (start) this.calendarMonth = new Date(start.getFullYear(), start.getMonth(), 1);
    }
    this.loadSignatoryOptions();
    this.loadDepartmentOptions(this.state.filters.source);
    this.loadCirculars();
  }

  applySearch(): void {
    const query = this.searchControl.value.trim();
    const clearingSearch = query === '' && this.search !== '';
    if (!clearingSearch && query.length < 3) {
      this.searchTooShort = true;
      return;
    }

    this.searchTooShort = false;
    this.search = query;
    if (clearingSearch) this.searchSort = 'score';
    this.submittedSearchOptions = {
      scope: this.scope,
      matchMode: this.exactPhrase && this.scope !== 'reference' ? 'phrase' : 'keyword'
    };
    this.onApply();
  }

  onSearchSortChange(sort: SearchSort): void {
    if (!this.search || sort === this.searchSort) return;
    this.searchSort = sort;
    this.onApply();
  }

  loadCirculars() {
    this.circularsRequest?.unsubscribe();
    this.loading = true;
    this.errorMessage = '';
    this.circularsRequest = this.apiService.getCircularsv2({
      search: this.search,
      search_scope: this.submittedSearchOptions.scope,
      match_mode: this.submittedSearchOptions.matchMode,
      sort: this.searchSort,
      source: this.state.filters.source,
      limit: this.pagination.limit,
      offset: this.pagination.offset,
      from_date: this.state.filters.from_date || undefined,
      to_date: this.state.filters.to_date || undefined,
      applicable_to_nse: this.state.filters.applicable_to_nse,
      signatory: this.state.filters.signatory || undefined,
      circular_nos: this.state.filters.circular_nos ? this.state.filters.circular_nos : undefined,
      department: this.state.filters.department || undefined,
      status: 'FETCHED'
    }).pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
      next: (data) => {
        this.circulars = data.data.circulars.map(c => ({
          ...c,
          normalizedSource: normalizeSource(c.source)
        }));
        this.total = data.pagination.total;
        this.loading = false;
      },
      error: (err) => {
        this.circulars = [];
        this.total = 0;
        this.loading = false;
        this.errorMessage = err.status === 400 && err.error?.error
          ? err.error.error
          : this.search ? 'Search is temporarily unavailable.' : 'Could not load circulars.';
      }
    });
  }

  @HostListener('document:click', ['$event'])
  onDocumentClick(event: MouseEvent): void {
    const target = event.target as HTMLElement | null;
    if (!target) return;

    if (this.showSignatoryDropdown && !target.closest('.browse-signatory')) {
      this.closeSignatoryDropdown();
    }


    if (this.showDepartmentDropdown && !target.closest('.multi-select')) {
      this.showDepartmentDropdown = false;
    }

    if (this.showApplicabilityDropdown && !target.closest('.browse-applicability')) {
      this.showApplicabilityDropdown = false;
    }

    if (this.showCustomDateRange && !target.closest('.browse-custom-date')) {
      this.closeCustomDateRange();
    }
  }


  loadSignatoryOptions(): void {
    this.signatoriesRequest?.unsubscribe();
    this.signatoryOptions = [];
    this.signatoryQuery = '';
    this.closeSignatoryDropdown();
    this.signatoriesRequest = this.apiService.getAvailableSignatories(this.state.filters.source).pipe(
      takeUntilDestroyed(this.destroyRef)
    ).subscribe({
      next: (data) => {
        this.signatoryOptions = data.items.map(i => i.name);
      },
      error: () => {
        this.signatoryOptions = [];
      }
    });
  }

  loadDepartmentOptions(source: ExchangeSource, applyFiltersOnLoad = false): void {
    this.apiService.getCircularDepartments(source).pipe(
      finalize(() => {
        if (applyFiltersOnLoad && source === this.state.filters.source) this.onApply();
      })
    ).subscribe({
      next: (data) => {
        if (source !== this.state.filters.source) return;
        this.departmentOptions = data.items.map(i => i.name);
        // Drop a previously-selected department that is no longer valid for the new source.
        if (this.state.filters.department && !this.departmentOptions.includes(this.state.filters.department)) {
          this.state.filters.department = '';
        }
      },
      error: () => {
        if (source === this.state.filters.source) this.departmentOptions = [];
      }
    });
  }

  toggleSignatoryDropdown(): void {
    if (!this.showSignatoryDropdown) {
      this.showDepartmentDropdown = false;
      this.signatoryQuery = '';
    }
    this.showSignatoryDropdown = !this.showSignatoryDropdown;
  }

  toggleDepartmentDropdown(): void {
    if (!this.showDepartmentDropdown) {
      this.showSignatoryDropdown = false;
    }
    this.showDepartmentDropdown = !this.showDepartmentDropdown;
  }

  closeDepartmentDropdown(): void {
    this.showDepartmentDropdown = false;
  }

  onDepartmentSelect(name: string): void {
    this.state.filters.department = name;
    this.showDepartmentDropdown = false;
    this.onApply();
  }

  onDepartmentClear(): void {
    this.state.filters.department = '';
    this.showDepartmentDropdown = false;
  }

  get hasDateRange(): boolean {
    return !!this.state.filters.from_date || !!this.state.filters.to_date;
  }

  get isCustomDateSelected(): boolean {
    return this.hasDateRange && this.state.filters.selectedyear === null && !this.selectedDatePreset;
  }

  get customDateLabel(): string {
    const start = this.formatCalendarDate(this.state.filters.from_date);
    const end = this.formatCalendarDate(this.state.filters.to_date);
    return end ? `${start} – ${end}` : start;
  }

  get calendarMonthLabel(): string {
    return this.calendarMonth.toLocaleDateString('en', { month: 'long', year: 'numeric' });
  }

  get calendarYears(): number[] {
    const currentYear = new Date().getFullYear();
    const lastYear = currentYear + 20;
    return Array.from({ length: lastYear - 1899 }, (_, index) => lastYear - index);
  }

  setCalendarMonth(month: number, year: number): void {
    this.calendarMonth = new Date(Number(year), Number(month), 1);
  }

  get calendarDays(): Array<Date | null> {
    const year = this.calendarMonth.getFullYear();
    const month = this.calendarMonth.getMonth();
    const firstWeekday = new Date(year, month, 1).getDay();
    const count = new Date(year, month + 1, 0).getDate();
    return [
      ...Array<Date | null>(firstWeekday).fill(null),
      ...Array.from({ length: count }, (_, i) => new Date(year, month, i + 1))
    ];
  }

  private parseCalendarDate(value: string): Date | null {
    if (!value) return null;
    const [year, month, day] = value.split('-').map(Number);
    return new Date(year, month - 1, day);
  }

  private toCalendarDateValue(date: Date): string {
    const month = String(date.getMonth() + 1).padStart(2, '0');
    const day = String(date.getDate()).padStart(2, '0');
    return `${date.getFullYear()}-${month}-${day}`;
  }

  private shiftCalendarDate(date: Date, months: number): Date {
    const targetMonth = date.getMonth() + months;
    const firstOfTarget = new Date(date.getFullYear(), targetMonth, 1);
    const finalDay = new Date(firstOfTarget.getFullYear(), firstOfTarget.getMonth() + 1, 0).getDate();
    return new Date(firstOfTarget.getFullYear(), firstOfTarget.getMonth(), Math.min(date.getDate(), finalDay));
  }

  private rangeForDatePreset(value: string, today: Date): { from: Date; to: Date } {
    const year = today.getFullYear();
    if (value === '1d') return { from: today, to: today };
    if (value === '1w') return { from: new Date(year, today.getMonth(), today.getDate() - 6), to: today };
    if (value === '1m') return { from: this.shiftCalendarDate(today, -1), to: today };
    if (value === '3m') return { from: this.shiftCalendarDate(today, -3), to: today };
    if (value === '6m') return { from: this.shiftCalendarDate(today, -6), to: today };
    const yearOffset = value === 'cy-1' ? 1 : value === 'cy-2' ? 2 : 0;
    const selectedYear = year - yearOffset;
    return {
      from: new Date(selectedYear, 0, 1),
      to: yearOffset === 0 ? today : new Date(selectedYear, 11, 31)
    };
  }

  private matchingDatePreset(): string {
    if (!this.hasDateRange) return '';
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    return this.datePresets.find(preset => {
      const range = this.rangeForDatePreset(preset.value, today);
      return this.state.filters.from_date === this.toCalendarDateValue(range.from) &&
        this.state.filters.to_date === this.toCalendarDateValue(range.to);
    })?.value ?? '';
  }

  selectDatePreset(value: string): void {
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    const range = this.rangeForDatePreset(value, today);
    this.applyDateRange(this.toCalendarDateValue(range.from), this.toCalendarDateValue(range.to), value);
  }

  toggleCustomDateRange(): void {
    if (this.showCustomDateRange) {
      this.closeCustomDateRange();
      return;
    }
    this.draftFromDate = this.state.filters.from_date;
    this.draftToDate = this.state.filters.to_date;
    this.showCustomDateRange = true;
  }

  closeCustomDateRange(): void {
    this.showCustomDateRange = false;
  }

  get canApplyCustomDateRange(): boolean {
    return !!this.draftFromDate && !!this.draftToDate && this.draftFromDate <= this.draftToDate;
  }

  applyCustomDateRange(): void {
    if (this.canApplyCustomDateRange) this.applyDateRange(this.draftFromDate, this.draftToDate);
  }

  private applyDateRange(fromDate: string, toDate: string, preset = ''): void {
    this.state.filters.selectedyear = null;
    this.state.filters.from_date = fromDate;
    this.state.filters.to_date = toDate;
    this.selectedDatePreset = preset;
    this.closeCustomDateRange();
    this.calendarStartSelection = '';
    this.onApply();
  }

  private formatCalendarDate(value: string): string {
    const date = this.parseCalendarDate(value);
    return date ? date.toLocaleDateString('en', { day: 'numeric', month: 'short', year: 'numeric' }) : '';
  }

  shiftCalendarMonth(amount: number): void {
    this.calendarMonth = new Date(this.calendarMonth.getFullYear(), this.calendarMonth.getMonth() + amount, 1);
  }

  isCalendarDateSelected(date: Date): boolean {
    const value = this.toCalendarDateValue(date);
    return value === this.state.filters.from_date || value === this.state.filters.to_date;
  }

  isCalendarDateInRange(date: Date): boolean {
    const value = this.toCalendarDateValue(date);
    return !!this.state.filters.from_date && !!this.state.filters.to_date &&
      value >= this.state.filters.from_date && value <= this.state.filters.to_date;
  }

  selectCalendarDate(date: Date): void {
    const value = this.toCalendarDateValue(date);
    this.state.filters.selectedyear = null;
    if (!this.calendarStartSelection) {
      this.calendarStartSelection = value;
      this.state.filters.from_date = value;
      this.state.filters.to_date = '';
      return;
    }
    if (value < this.calendarStartSelection) {
      this.calendarStartSelection = value;
      this.state.filters.from_date = value;
      this.state.filters.to_date = '';
      return;
    }
    this.state.filters.from_date = this.calendarStartSelection;
    this.state.filters.to_date = value;
    this.calendarStartSelection = '';
    this.showCustomDateRange = false;
    this.onApply();
  }

  get hasSignatories(): boolean {
    return this.state.filters.signatory.length > 0;
  }

  get filteredSignatories(): string[] {
    const query = this.signatoryQuery.trim().toLowerCase();
    return query ? this.signatoryOptions.filter(name => name.toLowerCase().includes(query)) : this.signatoryOptions;
  }

  get hasDepartment(): boolean {
    return this.state.filters.department !== '';
  }

  clearDateRange(): void {
    this.applyDateRange('', '');
  }

  clearSignatories(): void {
    this.state.filters.signatory = [];
    this.showSignatoryDropdown = false;
    this.onApply();
  }

  clearDepartment(): void {
    this.state.filters.department = '';
    this.showDepartmentDropdown = false;
    this.onApply();
  }

  closeSignatoryDropdown(): void {
    this.showSignatoryDropdown = false;
  }

  isSignatorySelected(name: string): boolean {
    return this.state.filters.signatory.includes(name);
  }

  toggleSignatory(name: string, checked: boolean): void {
    if (checked === this.isSignatorySelected(name)) return;
    this.state.filters.signatory = checked
      ? [...this.state.filters.signatory, name]
      : this.state.filters.signatory.filter(signatory => signatory !== name);
    this.onApply();
  }

  onApplicableToNseChange(value: boolean | null): void {
    this.showApplicabilityDropdown = false;
    if (this.state.filters.applicable_to_nse === value) return;
    this.state.filters.applicable_to_nse = value;
    this.onApply();
  }

  onExchangeChange(value: ExchangeSource): void {
    if (value === this.state.filters.source) return;
    this.state.filters.source = value;
    this.state.filters.signatory = [];
    this.loadSignatoryOptions();
    this.departmentOptions = [];
    this.closeDepartmentDropdown();
    const hasDepartment = this.hasDepartment;
    this.loadDepartmentOptions(value, hasDepartment);
    if (!hasDepartment) this.onApply();
  }

  onApply(): void {
    if (this.search) this.closeSignatoryDropdown();
    this.pagination.offset = 0;
    this.pageInput = '';
    this.loadCirculars();

  }

  onPrevPage(): void {
    if (!this.canGoPrev) return;
    this.pagination.offset = Math.max(0, this.pagination.offset - this.pagination.limit);
    this.pageInput = '';
    this.loadCirculars();
  }

  onNextPage(): void {
    if (!this.canGoNext) return;
    this.pagination.offset += this.pagination.limit;
    this.pageInput = '';
    this.loadCirculars();
  }

  onGoToPage(): void {
    const raw = Number(this.pageInput);
    if (!Number.isFinite(raw) || raw < 1) {
      this.pageInput = '';
      return;
    }
    const target = Math.min(this.totalPages, Math.max(1, Math.floor(raw)));
    this.pagination.offset = (target - 1) * this.pagination.limit;
    this.pageInput = '';
    this.loadCirculars();
  }
  navigateToCircular(circularId: string, circ: any): void {
    console.log("Navigating to circular:", circularId, circ);
    this.router.navigate(['/circular', circularId]);
  }
  clearFilters(): void {
    this.state.filters.selectedyear = null;
    this.selectedDatePreset = '';
    this.showCustomDateRange = false;
    this.calendarStartSelection = '';
    this.state.filters.source = ExchangeSource.SEBI;
    this.state.filters.from_date = '';
    this.state.filters.to_date = '';
    this.state.filters.signatory = [];
    this.state.filters.applicable_to_nse = null;
    this.state.filters.department = '';
    this.state.filters.circular_nos = [];
    this.searchControl.reset();
    this.search = '';
    this.searchSort = 'score';
    this.searchTooShort = false;
    this.scope = 'all';
    this.exactPhrase = false;
    this.loadSignatoryOptions();
    this.loadDepartmentOptions(ExchangeSource.SEBI);
    this.onApply();
  }

  getCleanSorurce(source: string) {
    return source.trim().replace(/_/g, " ");
  }


  onYearSelect(year: number | null): void {
    this.state.filters.selectedyear = year;
    this.selectedDatePreset = '';
    this.showCustomDateRange = false;
    this.calendarStartSelection = '';
    if (year !== null) {
      this.state.filters.from_date = `${year}-01-01`;
      this.state.filters.to_date = `${year}-12-31`;
    } else {
      this.state.filters.from_date = '';
      this.state.filters.to_date = '';
    }
    this.onApply();
  }

  onCustomDateRangeClick(): void {
    this.selectedDatePreset = '';
    if (this.state.filters.selectedyear !== null) {
      this.state.filters.from_date = '';
      this.state.filters.to_date = '';
      this.state.filters.selectedyear = null;
    }
    if (this.state.filters.from_date) {
      const start = this.parseCalendarDate(this.state.filters.from_date);
      if (start) this.calendarMonth = new Date(start.getFullYear(), start.getMonth(), 1);
    }
    this.calendarStartSelection = '';
    this.showCustomDateRange = true;
  }
}
