export type FileCategory = 'word' | 'excel' | 'powerpoint' | 'outros';

export type CategoryFilter = 'all' | FileCategory;

export interface DocumentFile {
  readonly name: string;
  readonly extension: string;
  readonly description: string;
  readonly category: FileCategory;
  readonly icon: string;
  readonly path: string;
}

export interface CategoryOption {
  readonly id: CategoryFilter;
  readonly label: string;
}

export const CATEGORY_OPTIONS: readonly CategoryOption[] = [
  { id: 'all', label: 'Todos' },
  { id: 'word', label: 'Word' },
  { id: 'excel', label: 'Excel' },
  { id: 'powerpoint', label: 'PowerPoint' },
  { id: 'outros', label: 'Outros' },
];

function documentFile(
  name: string,
  description: string,
  category: FileCategory,
  icon: string,
): DocumentFile {
  return {
    name,
    extension: name.split('.').pop()?.toUpperCase() ?? '',
    description,
    category,
    icon,
    path: `docs/${name}`,
  };
}

export const DOCUMENTS: readonly DocumentFile[] = [
  documentFile('Aprt1.potx', 'Modelo de apresentação em PowerPoint', 'powerpoint', 'slideshow'),
  documentFile('Aprt1.pptx', 'Apresentação pronta em PowerPoint', 'powerpoint', 'slideshow'),
  documentFile(
    'Configurar-Lider.reg',
    'Arquivo de registro para configuração do Líder',
    'outros',
    'settings',
  ),
  documentFile('Doc1.docx', 'Documento de texto em Word', 'word', 'description'),
  documentFile('Doc1.dotx', 'Modelo de documento em Word', 'word', 'description'),
  documentFile('Exc1.xlsx', 'Planilha em Excel', 'excel', 'table_chart'),
  documentFile('Exc1.xltx', 'Modelo de planilha em Excel', 'excel', 'table_chart'),
  documentFile(
    'RELATÓRIO_DEPESAS_VERNET.xls',
    'Relatório de despesas em Excel',
    'excel',
    'table_chart',
  ),
  documentFile(
    'logo-qw.png',
    'Logo da empresa',
    'outros',
    'image',
  ),
];
