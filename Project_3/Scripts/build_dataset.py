"""Build a licensed bird identification dataset from iNaturalist public API.
Run from any directory: python Scripts/build_dataset.py
Uses a Virginia-clipped bounding box, not an official county definition.
One photo per observation; metadata-balanced observer-grouped splits; exact deduplication.
API calls are paced; existing responses/images are cached. No credentials required.

Pipeline overview (each step is marked with a "STEP" comment below):
  1. Audit how many research-grade observations each species has in the study area.
  2. For each of the 12 chosen species, pull the latest 200 observations and keep
     only eligible ones (correct species, exact location, openly licensed photo).
  3. Pick up to --per-species observations per species, rotating across observers.
  4. Download each photo, confirm it decodes, and record its size and SHA-256 hash.
  5. Drop failed downloads and byte-identical duplicate images.
  6. Assign whole observers to train/validation/test (about 60/20/20) so that no
     photographer appears in more than one split.
  7. Write the CSV tables (Data/) and a JSON build summary (Output/EDA/).

Outputs: Data/species_availability.csv, Data/selected_species.csv,
Data/download_manifest.csv (every selected row, including failures),
Data/bird_images.csv (usable unique images with splits), Data/images/,
Data/raw/ (cached API responses), Output/EDA/build_summary.json.
"""
from pathlib import Path
import argparse,csv,hashlib,json,time,random,datetime,urllib.request,urllib.parse
from concurrent.futures import ThreadPoolExecutor
from PIL import Image
# Project_3/ folder (this file lives in Project_3/Scripts/), so paths work from any directory.
ROOT=Path(__file__).resolve().parents[1]
# Base URL of the public iNaturalist API (v1); no login or API key is needed.
BASE='https://api.inaturalist.org/v1/'
# Only photos under these Creative Commons licenses are allowed, so the images can be
# redistributed with attribution. Maps iNaturalist's license code to the license URL.
LICENSES={'cc0':'https://creativecommons.org/publicdomain/zero/1.0/','cc-by':'https://creativecommons.org/licenses/by/4.0/','cc-by-sa':'https://creativecommons.org/licenses/by-sa/4.0/'}
# Fix the study area and observation-date cutoff for a reproducible snapshot.
#   taxon_id 3      = birds (class Aves); replaced per species in STEP 2
#   place_id 7      = Virginia; swlat/swlng/nelat/nelng clip it to a southwest Virginia box
#   quality_grade   = 'research' (community-confirmed IDs), captive='false' (wild birds only)
#   photos/photo_license = must have a photo under one of the LICENSES above
#   d2              = only observations made on or before 2026-11-05
FILTER={'taxon_id':3,'place_id':7,'swlat':36.54,'swlng':-83.68,'nelat':37.95,'nelng':-79.65,'quality_grade':'research','captive':'false','photos':'true','photo_license':','.join(LICENSES),'d2':'2026-11-05'}
# Retain the twelve species selected during the initial regional coverage audit.
# These are iNaturalist taxon IDs (e.g. 9083 = Northern Cardinal); names are written
# to Data/selected_species.csv and Data/class_mapping.json.
IDS=[12727,9744,4956,9100,9083,17008,11901,12942,145310,8021,3454,144814]
# Preserve original API responses so a rerun does not silently change labels.
# fetch(): return the JSON for `url`. If a cached copy exists at `path`, use it and make
# no network call. Otherwise request it (up to 3 tries, waiting 1 s then 2 s between
# failures), save it to `path`, and pause 1.1 s to stay under the API rate limit.
def fetch(url,path):
 if path.exists():return json.loads(path.read_text())
 for attempt in range(3):
  try:
   req=urllib.request.Request(url,headers={'User-Agent':'DS4002-SouthwestVirginiaBirds-Pilot/0.1'})
   with urllib.request.urlopen(req,timeout=35) as r:data=json.load(r)
   path.write_text(json.dumps(data));time.sleep(1.1);return data
  except Exception:
   # Give up after the third failure; otherwise back off and retry.
   if attempt==2:raise
   time.sleep(2**attempt)
# table(): write a list of dicts to a CSV file, using the first row's keys as the header.
# Does nothing if the list is empty.
def table(path,rows):
 if not rows:return
 with path.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
# Validate media before including a record in the final analysis table.
# download(): fetch one image (skipped if already on disk), check that Pillow can open it,
# and add width, height, sha256, and download_status='ok' to the row. On any error the row
# is kept but marked with the error name (e.g. 'HTTPError') so it is excluded in STEP 5.
def download(row):
 path=ROOT/row['image_path'];path.parent.mkdir(exist_ok=True,parents=True)
 try:
  if not path.exists():
   req=urllib.request.Request(row['image_url'],headers={'User-Agent':'DS4002-Birds-Pilot/0.1'})
   with urllib.request.urlopen(req,timeout=30) as r:path.write_bytes(r.read())
  # verify() checks file integrity but leaves the image unusable, so reopen to read its size.
  with Image.open(path) as im:im.verify()
  with Image.open(path) as im:row.update(width=im.width,height=im.height)
  row.update(sha256=hashlib.sha256(path.read_bytes()).hexdigest(),download_status='ok')
 except Exception as e:row.update(width='',height='',sha256='',download_status=type(e).__name__)
 return row
def main():
 # --per-species sets the maximum number of images kept per species (default 60).
 parser=argparse.ArgumentParser();parser.add_argument('--per-species',type=int,default=60);args=parser.parse_args()
 (ROOT/'Output/EDA').mkdir(parents=True,exist_ok=True)
 raw=ROOT/'Data/raw';raw.mkdir(parents=True,exist_ok=True)
 # STEP 1: species availability audit. Count matching observations for every bird
 # species in the study area (top 100) and save it as Data/species_availability.csv.
 url=BASE+'observations/species_counts?'+urllib.parse.urlencode(dict(FILTER,per_page=100))
 counts=fetch(url,raw/'species_counts.json')
 audit=[{'taxon_id':r['taxon']['id'],'scientific_name':r['taxon']['name'],'common_name':r['taxon'].get('preferred_common_name',''),'matching_observations':r['count'],'rank':r['taxon']['rank']} for r in counts['results']]
 table(ROOT/'Data/species_availability.csv',audit)
 # rows = every selected observation across species; species = one summary row per species.
 rows=[];species=[]
 for taxon_id in IDS:
  # STEP 2: get the 200 most recent matching observations for this species (cached in Data/raw/).
  params=dict(FILTER,taxon_id=taxon_id,per_page=200,order_by='id',order='desc')
  data=fetch(BASE+'observations?'+urllib.parse.urlencode(params),raw/f'observations_{taxon_id}_200.json')
  candidates=[]
  for o in data['results']:
   t=o.get('taxon',{})
   # Skip observations identified only to genus/subspecies or to a different taxon.
   if t.get('rank')!='species' or t.get('id')!=taxon_id:continue
   # Skip observations whose location is hidden or blurred, since they may fall outside the study area.
   if o.get('geoprivacy') in ('obscured','private') or o.get('taxon_geoprivacy') in ('obscured','private') or o.get('obscured'):continue
   # Keep only openly licensed photos; skip the observation if it has none.
   photos=[p for p in o.get('photos',[]) if p.get('license_code') in LICENSES]
   if not photos:continue
   # Use only the first licensed photo (one image per observation avoids near-duplicates).
   # n is a stable 0-99 number derived from the observer ID; it gives a provisional
   # 70/15/15 split that is replaced by the balanced observer split in STEP 6.
   p=photos[0];user=o['user']['id'];n=int(hashlib.sha256(f'4002:{user}'.encode()).hexdigest(),16)%100
   date=o.get('observed_on') or ''
   # One metadata row per candidate: IDs, names, date, observer, license and attribution,
   # source URLs, the 'medium' size image URL, and where the image will be saved locally.
   candidates.append({'observation_id':o['id'],'photo_id':p['id'],'taxon_id':taxon_id,'scientific_name':t['name'],'common_name':t.get('preferred_common_name',''),'observed_on':date,'month':date[5:7] if len(date)>=7 else '', 'observer_id':user,'place_guess':o.get('place_guess',''),'quality_grade':o['quality_grade'],'photo_license':p['license_code'],'license_url':LICENSES[p['license_code']],'attribution':p.get('attribution',''),'observation_url':o.get('uri',f"https://www.inaturalist.org/observations/{o['id']}"),'photo_url':f"https://www.inaturalist.org/photos/{p['id']}",'image_url':p['url'].replace('/square.','/medium.'),'image_path':f"Data/images/{taxon_id}/{p['id']}.jpg",'provisional_split':'train' if n<70 else 'validation' if n<85 else 'test'})
  # STEP 3: choose up to --per-species observations for this species.
  # Round-robin observers instead of letting prolific photographers dominate.
  # Group candidates by observer, shuffle both with a fixed seed (4002 + taxon_id) so the
  # choice is reproducible, then take each observer's 1st photo, then each one's 2nd, and
  # so on (at most 8 rounds) until the per-species limit is reached.
  from collections import defaultdict
  buckets=defaultdict(list)
  random.Random(4002+taxon_id).shuffle(candidates)
  for row in candidates:buckets[row['observer_id']].append(row)
  users=sorted(buckets);random.Random(4002+taxon_id).shuffle(users)
  chosen=[]
  for round_index in range(8):
   for user in users:
    if round_index<len(buckets[user]) and len(chosen)<args.per_species:chosen.append(buckets[user][round_index])
  rows+=chosen
  # Record per-species totals for Data/selected_species.csv.
  species.append({'taxon_id':taxon_id,'common_name':chosen[0]['common_name'] if chosen else '', 'api_matching_observations':data['total_results'],'eligible_in_latest_200':len(candidates),'selected':len(chosen)})
  print('Selected',taxon_id,len(chosen),'from',len(buckets),'observers',flush=True)
 # STEP 4: download and validate all selected images, 4 at a time. pool.map keeps the
 # original row order, so results line up with `rows`. Prints progress every 50 images.
 with ThreadPoolExecutor(max_workers=4) as pool:
  downloaded=[]
  for i,r in enumerate(pool.map(download,rows),1):
   downloaded.append(r)
   if i%50==0:print('Downloaded/checked',i,'of',len(rows),flush=True)
  rows=downloaded
 # STEP 5: remove failed downloads and exact duplicates.
 # Keep one copy of each successfully decoded image byte sequence.
 # Images with the same SHA-256 hash are byte-identical; only the first one is kept.
 seen=set();final=[]
 for r in rows:
  if r['download_status']!='ok':continue
  if r['sha256'] in seen:continue
  seen.add(r['sha256']);final.append(r)
 # STEP 6: observer-grouped train/validation/test split.
 # Assign observer groups using metadata only, never model performance.
 # matrix[u][t] = number of kept images observer u contributed for species t.
 # Every observer goes entirely into one split, so the same photographer (and their camera,
 # backyard, and style) never appears in both training and test data.
 import numpy as np
 users=sorted({r['observer_id'] for r in final}); taxa=sorted({r['taxon_id'] for r in final})
 matrix=np.array([[sum(r['observer_id']==u and r['taxon_id']==t for r in final) for t in taxa] for u in users])
 totals=matrix.sum(axis=0);rng=np.random.default_rng(4002);best=None
 # Try 5000 random observer assignments (seeded with 4002, each observer drawn 60/20/20)
 # and keep the one with the lowest loss. The loss is the squared gap between each split's
 # share of every species and the 60/20/20 target, plus a penalty of 100 for each
 # split-species pair with fewer than 3 images, so every species appears in every split.
 for trial in range(5000):
  assignments=rng.choice(3,size=len(users),p=[.6,.2,.2])
  counts=np.array([matrix[assignments==k].sum(axis=0) for k in range(3)])
  loss=((counts/totals-np.array([.6,.2,.2])[:,None])**2).sum()+100*(counts<3).sum()
  if best is None or loss<best[0]:best=(loss,assignments.copy())
 # Apply the best assignment (0=train, 1=validation, 2=test) and drop the provisional split.
 mapping={u:['train','validation','test'][int(k)] for u,k in zip(users,best[1])}
 for r in final:r['split']=mapping[r['observer_id']];r.pop('provisional_split',None)
 # Rows not in `final` (failed or duplicate) get an empty split in the manifest.
 for r in rows:
  r.pop('provisional_split',None);r.setdefault('split','')
 # STEP 7: write outputs. download_manifest.csv has every selected row (including failures);
 # bird_images.csv has only the usable unique images used for analysis.
 table(ROOT/'Data/download_manifest.csv',rows);table(ROOT/'Data/bird_images.csv',final);table(ROOT/'Data/selected_species.csv',species)
 # Build summary: retrieval time, filters, counts of selected/usable/failed/duplicate images,
 # number of observers and species, and image counts per split.
 summary={'retrieved_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'filters':FILTER,'selected_taxon_ids':IDS,'rows_selected':len(rows),'usable_unique_images':len(final),'download_failures':sum(r['download_status']!='ok' for r in rows),'exact_duplicates_removed':sum(r['download_status']=='ok' for r in rows)-len(final),'observers':len({r['observer_id'] for r in final}),'species':len(set(r['taxon_id'] for r in final)),'split_counts':{s:sum(r['split']==s for r in final) for s in ['train','validation','test']}}
 (ROOT/'Output/EDA/build_summary.json').write_text(json.dumps(summary,indent=2));print(json.dumps(summary),flush=True)
if __name__=='__main__':main()
