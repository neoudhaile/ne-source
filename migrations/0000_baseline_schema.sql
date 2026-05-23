--
-- PostgreSQL database dump
--

\restrict hJweE6bOJ1XmWAGl9pRay4GV7HbjZc4XgyqL6y3WWfM4CWWLOaQqUzPGcJOH235

-- Dumped from database version 15.17 (Debian 15.17-1.pgdg13+1)
-- Dumped by pg_dump version 15.17 (Debian 15.17-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: pipeline_runs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.pipeline_runs (
    id integer NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    status text DEFAULT 'running'::text NOT NULL,
    inserted integer DEFAULT 0 NOT NULL,
    skipped_geo integer DEFAULT 0 NOT NULL,
    skipped_dupe integer DEFAULT 0 NOT NULL,
    total_leads integer,
    error_message text,
    triggered_by text DEFAULT 'ui'::text,
    cost numeric(8,4) DEFAULT 0,
    CONSTRAINT pipeline_runs_status_check CHECK ((status = ANY (ARRAY['running'::text, 'completed'::text, 'failed'::text])))
);


--
-- Name: pipeline_runs_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.pipeline_runs_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: pipeline_runs_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.pipeline_runs_id_seq OWNED BY public.pipeline_runs.id;


--
-- Name: smb_leads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.smb_leads (
    id integer NOT NULL,
    company text NOT NULL,
    owner_name text,
    company_email text,
    company_phone text,
    address text,
    city text,
    state text DEFAULT 'CA'::text,
    zipcode text,
    website text,
    industry text,
    google_place_id text,
    rating numeric(2,1),
    review_count integer,
    ownership_type text,
    distance_miles numeric(5,1),
    latitude numeric(10,7),
    longitude numeric(10,7),
    openmart_id text,
    status text DEFAULT 'new'::text,
    source text DEFAULT 'openmart'::text,
    raw_data jsonb,
    created_at timestamp without time zone DEFAULT now(),
    owner_email text,
    owner_phone text,
    owner_linkedin text,
    employee_count integer,
    key_staff text[],
    year_established integer,
    services_offered text[],
    company_description text,
    revenue_estimate text,
    certifications text[],
    review_summary text,
    facebook_url text,
    yelp_url text,
    google_maps_url text,
    enrichment_meta jsonb,
    generated_subject text,
    generated_email text,
    tier text,
    tier_reason text,
    run_id integer,
    company_linkedin text
);


--
-- Name: smb_leads_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.smb_leads_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: smb_leads_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.smb_leads_id_seq OWNED BY public.smb_leads.id;


--
-- Name: pipeline_runs id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.pipeline_runs ALTER COLUMN id SET DEFAULT nextval('public.pipeline_runs_id_seq'::regclass);


--
-- Name: smb_leads id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.smb_leads ALTER COLUMN id SET DEFAULT nextval('public.smb_leads_id_seq'::regclass);


--
-- Name: pipeline_runs pipeline_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.pipeline_runs
    ADD CONSTRAINT pipeline_runs_pkey PRIMARY KEY (id);


--
-- Name: smb_leads smb_leads_google_place_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.smb_leads
    ADD CONSTRAINT smb_leads_google_place_id_key UNIQUE (google_place_id);


--
-- Name: smb_leads smb_leads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.smb_leads
    ADD CONSTRAINT smb_leads_pkey PRIMARY KEY (id);


--
-- Name: idx_pipeline_runs_started_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_pipeline_runs_started_at ON public.pipeline_runs USING btree (started_at DESC);


--
-- PostgreSQL database dump complete
--

\unrestrict hJweE6bOJ1XmWAGl9pRay4GV7HbjZc4XgyqL6y3WWfM4CWWLOaQqUzPGcJOH235

