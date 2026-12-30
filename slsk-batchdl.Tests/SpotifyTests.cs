using System.Net;
using Extractors;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using SpotifyAPI.Web;
using SpotifyAPI.Web.Http;

namespace Tests.SpotifyTests
{
    [TestClass]
    public class SpotifyPlaylistTests
    {
        // Answers like Spotify has since February 2026: /playlists/{id}/tracks is forbidden,
        // and the tracks are under /playlists/{id}/items in a field named "item".
        private class FakeSpotify : IHTTPClient
        {
            public int TrackCount = 3;
            public readonly List<(HttpMethod Method, string Path, string? Body)> Requests = new();

            public Task<IResponse> DoRequest(IRequest request, CancellationToken cancel = default)
            {
                string path = request.Endpoint.ToString();
                Requests.Add((request.Method, path, request.Body as string));

                var (status, body) = path switch
                {
                    "playlists/abc" => (HttpStatusCode.OK, """{"id":"abc","name":"My playlist","type":"playlist"}"""),
                    "playlists/abc/items" when request.Method == HttpMethod.Get => (HttpStatusCode.OK, ItemsPage(request)),
                    "playlists/abc/items" => (HttpStatusCode.OK, """{"snapshot_id":"x"}"""),
                    _ => (HttpStatusCode.Forbidden, """{"error":{"status":403,"message":"Forbidden"}}"""),
                };

                return Task.FromResult<IResponse>(new Response(new Dictionary<string, string>())
                {
                    StatusCode = status,
                    ContentType = "application/json",
                    Body = body,
                });
            }

            private string ItemsPage(IRequest request)
            {
                int limit = int.Parse(request.Parameters["limit"]);
                int offset = int.Parse(request.Parameters["offset"]);
                var items = Enumerable.Range(offset, Math.Max(0, Math.Min(limit, TrackCount - offset))).Select(ItemJson);
                return $$"""{"items":[{{string.Join(",", items)}}],"limit":{{limit}},"offset":{{offset}},"total":{{TrackCount}}}""";
            }

            private static string ItemJson(int i) => i switch
            {
                1 => """{"is_local":false,"item":null}""",
                2 => """{"is_local":false,"item":{"type":"episode","name":"A podcast","uri":"spotify:episode:2","duration_ms":1000}}""",
                _ => """{"is_local":false,"item":{"type":"track","name":"Title #","uri":"spotify:track:#","duration_ms":215000,"album":{"name":"Album #"},"artists":[{"name":"Artist #"},{"name":"Other"}]}}""".Replace("#", i.ToString()),
            };

            public void SetRequestTimeout(TimeSpan timeout) { }
            public void Dispose() { }
        }

        private static Spotify CreateClient(FakeSpotify http)
            => new(new SpotifyClient(SpotifyClientConfig.CreateDefault("token").WithHTTPClient(http)));

        private const string Url = "https://open.spotify.com/playlist/abc?si=123";

        [TestMethod]
        public async Task GetPlaylist_ReadsTracksFromItemsEndpoint()
        {
            var http = new FakeSpotify();
            var (name, id, tracks) = await CreateClient(http).GetPlaylist(Url);

            Assert.AreEqual("My playlist", name);
            Assert.AreEqual("abc", id);
            Assert.AreEqual(1, tracks.Count, "The unavailable track and the podcast episode should be skipped");
            Assert.AreEqual("Artist 0", tracks[0].Artist);
            Assert.AreEqual("Title 0", tracks[0].Title);
            Assert.AreEqual("Album 0", tracks[0].Album);
            Assert.AreEqual(215, tracks[0].Length);
            Assert.AreEqual("spotify:track:0", tracks[0].URI);
            Assert.IsFalse(http.Requests.Any(r => r.Path.EndsWith("/tracks")));
        }

        [TestMethod]
        public async Task GetPlaylist_LoadsAllPages()
        {
            var http = new FakeSpotify { TrackCount = 120 };
            var (_, _, tracks) = await CreateClient(http).GetPlaylist(Url);

            Assert.AreEqual(118, tracks.Count);
            Assert.AreEqual("Title 119", tracks[^1].Title);
            Assert.AreEqual(3, http.Requests.Count(r => r.Path.EndsWith("/items")));
        }

        [TestMethod]
        public async Task RemoveTrackFromPlaylist_SendsItems()
        {
            var http = new FakeSpotify();
            await CreateClient(http).RemoveTrackFromPlaylist("abc", "spotify:track:0");

            var request = http.Requests.Single();
            Assert.AreEqual(HttpMethod.Delete, request.Method);
            Assert.AreEqual("playlists/abc/items", request.Path);
            StringAssert.Contains(request.Body, "\"items\":[{\"uri\":\"spotify:track:0\"}]");
        }
    }
}
