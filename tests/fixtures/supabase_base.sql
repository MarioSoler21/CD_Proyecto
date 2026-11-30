-- Esquema mínimo que imita la base de Supabase de Diprocar, SOLO para pruebas locales/CI
-- del pipeline (00_extraer_supabase.py y 07_publicar_supabase.py) contra un Postgres en Docker.
-- Columnas tomadas de supabase/schema.sql + src/types/index.ts del repo de la app.

do $$ begin
  if not exists (select 1 from pg_roles where rolname = 'anon') then create role anon nologin; end if;
  if not exists (select 1 from pg_roles where rolname = 'authenticated') then create role authenticated nologin; end if;
  if not exists (select 1 from pg_roles where rolname = 'service_role') then create role service_role nologin bypassrls; end if;
end $$;

create table public."Vendedores" (
  id serial primary key, nombre text not null, email text, activo boolean not null default true,
  rol text not null default 'vendedor', password_hash text
);
create table public."Rutas" (id serial primary key, nombre varchar not null unique);
create table public."Clientes" (
  "ID_Cliente" serial primary key, "Codigo" text not null unique, "RTN" text, direccion text,
  departamento text, municipio text, propietario text, activo boolean not null default true,
  token text, vendedor_id integer references public."Vendedores"(id), id_ruta integer references public."Rutas"(id)
);
create table public."Producto" (
  "ID_Producto" integer primary key, "Nombre_Producto" text not null, "Marca" text, "Categoria" text,
  "Familia" text, "Unidad_Medida" text not null default 'UNIDAD', aliases text[], activo boolean not null default true
);
create table public."Pedido" (
  "ID_Pedido" integer primary key, "ID_Cliente" integer not null references public."Clientes"("ID_Cliente"),
  "Fecha_Creacion" timestamptz not null default now(), "Fecha_Entrega" date not null,
  "Tipo_Pedido" text not null check ("Tipo_Pedido" in ('App','Manual')), notas text,
  estado text, despachado_por text, despachado_en timestamptz, id_ruta integer
);
create table public."Detalle_Pedido" (
  "ID_Pedido" integer not null references public."Pedido"("ID_Pedido"),
  "ID_Producto" integer not null references public."Producto"("ID_Producto"),
  "Cantidad" numeric not null check ("Cantidad" > 0),
  primary key ("ID_Pedido", "ID_Producto")
);
-- igual que en Supabase: RLS activado en las tablas de la app
alter table public."Pedido" enable row level security;
alter table public."Detalle_Pedido" enable row level security;
alter table public."Clientes" enable row level security;
alter table public."Producto" enable row level security;
alter table public."Vendedores" enable row level security;
