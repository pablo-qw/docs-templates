import { ComponentFixture, TestBed } from '@angular/core/testing';
import { DOCUMENTS } from '../models/document-file.model';
import { DocumentCard } from './document-card';

describe('DocumentCard', () => {
  let component: DocumentCard;
  let fixture: ComponentFixture<DocumentCard>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [DocumentCard],
    }).compileComponents();

    fixture = TestBed.createComponent(DocumentCard);
    component = fixture.componentInstance;
    fixture.componentRef.setInput('file', DOCUMENTS[0]);
    await fixture.whenStable();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should render the document name and download link', () => {
    const compiled = fixture.nativeElement as HTMLElement;

    expect(compiled.querySelector('.file-card__name')?.textContent).toContain('Aprt1.potx');

    const downloadLink = compiled.querySelector('a[download]');
    expect(downloadLink?.getAttribute('href')).toBe('docs/Aprt1.potx');
  });
});
