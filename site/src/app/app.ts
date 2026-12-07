import { DOCUMENT } from '@angular/common';
import { Clipboard } from '@angular/cdk/clipboard';
import { ChangeDetectionStrategy, Component, VERSION, computed, inject, signal } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatCardModule } from '@angular/material/card';
import { MatChipListboxChange, MatChipsModule } from '@angular/material/chips';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatIconModule, MatIconRegistry } from '@angular/material/icon';
import { MatInputModule } from '@angular/material/input';
import { MatSnackBar } from '@angular/material/snack-bar';

import { DocumentCard } from './document-card/document-card';
import {
  CATEGORY_OPTIONS,
  CategoryFilter,
  DOCUMENTS,
  DocumentFile,
} from './models/document-file.model';

@Component({
  selector: 'app-root',
  imports: [
    DocumentCard,
    MatButtonModule,
    MatCardModule,
    MatChipsModule,
    MatFormFieldModule,
    MatIconModule,
    MatInputModule,
  ],
  templateUrl: './app.html',
  styleUrl: './app.scss',
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class App {
  private readonly clipboard = inject(Clipboard);
  private readonly document = inject(DOCUMENT);
  private readonly snackBar = inject(MatSnackBar);

  protected readonly angularVersion = VERSION.major;
  protected readonly categories = CATEGORY_OPTIONS;
  protected readonly totalFiles = DOCUMENTS.length;
  protected readonly query = signal('');
  protected readonly category = signal<CategoryFilter>('all');

  protected readonly filteredFiles = computed(() => {
    const term = this.query().trim().toLocaleLowerCase('pt-BR');
    const category = this.category();

    return DOCUMENTS.filter((file) => {
      const matchesCategory = category === 'all' || file.category === category;
      const searchable = `${file.name} ${file.extension} ${file.description}`.toLocaleLowerCase(
        'pt-BR',
      );

      return matchesCategory && (term.length === 0 || searchable.includes(term));
    });
  });

  protected readonly activeCategoryLabel = computed(() => {
    const selected = CATEGORY_OPTIONS.find((option) => option.id === this.category());

    return selected?.id === 'all' ? 'Todos os arquivos' : `Arquivos de ${selected?.label}`;
  });

  constructor() {
    inject(MatIconRegistry).setDefaultFontSetClass('material-symbols-outlined');
  }

  protected updateQuery(event: Event): void {
    this.query.set((event.target as HTMLInputElement).value);
  }

  protected clearSearch(): void {
    this.query.set('');
  }

  protected selectCategory(event: MatChipListboxChange): void {
    this.category.set((event.value as CategoryFilter | undefined) ?? 'all');
  }

  protected countFor(category: CategoryFilter): number {
    return category === 'all'
      ? DOCUMENTS.length
      : DOCUMENTS.filter((file) => file.category === category).length;
  }

  protected clearFilters(): void {
    this.query.set('');
    this.category.set('all');
  }

  protected copyLink(file: DocumentFile): void {
    const url = new URL(file.path, this.document.baseURI).href;
    const copied = this.clipboard.copy(url);

    this.snackBar.open(
      copied ? 'Link copiado para a área de transferência.' : 'Não foi possível copiar o link.',
      'Fechar',
      {
        duration: 3000,
        horizontalPosition: 'center',
        verticalPosition: 'bottom',
      },
    );
  }
}
