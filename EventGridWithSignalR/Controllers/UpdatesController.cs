using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.SignalR;
using EventGridWithSignalR.Hubs;
using EventGridWithSignalR.Models;
using System.Text.Json;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Text;
using System.Text.Json.Serialization;
using Newtonsoft.Json.Linq;

namespace EventGridWithSignalR.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class UpdatesController : Controller
    {
        private bool EventTypeSubscriptionValidation 
         => HttpContext.Request.Headers["aeg-event-type"].FirstOrDefault() == "SubscriptionValidation";

         private bool EventTypeNotification
         => HttpContext.Request.Headers["aeg-event-type"].FirstOrDefault() == "Notification";
        private readonly IHubContext<GridEventsHub> _hubContext;

        public UpdatesController(IHubContext<GridEventsHub> gridEventsHubContext)
        {
            _hubContext = gridEventsHubContext;
        }

        public async Task<IActionResult> Options()
        {
            var webhookRequestOrigin = HttpContext.Request.Headers["Webhook-Request-Origin"].FirstOrDefault();
            var webhookRequestCallback = HttpContext.Request.Headers["Webhook-Request-Callback"].FirstOrDefault();
            var webhookRequestRate = HttpContext.Request.Headers["Webhook-Request-Rate"].FirstOrDefault();
            if (!string.IsNullOrEmpty(webhookRequestOrigin))
            {
                HttpContext.Response.Headers.Append("WebHook-Allowed-Origin", webhookRequestOrigin);
            }
            HttpContext.Response.Headers.Append("WebHook-Allowed-Rate", "*");
            return Ok();
        }

        [HttpPost]
        public async Task<IActionResult> Post([FromBody] List<GridEvent<object>> events)
        {
            using var reader = new StreamReader(Request.Body, Encoding.UTF8);
            {
                var jsonContent = await reader.ReadToEndAsync();
                if(EventTypeSubscriptionValidation)
                {
                    // Handle the subscription validation event
                    var validationEvent = JsonSerializer.Deserialize<List<GridEvent<Dictionary<string, string>>>>(jsonContent).First();
                    await _hubContext.Clients.All.SendAsync(
                        "gridupdate",
                        validationEvent.Id,
                        validationEvent.EventType,
                        validationEvent.Subject,
                        validationEvent.EventTime.ToLongTimeString(),
                        jsonContent.ToString()
                    );
                    var validationCode = validationEvent.Data["validationCode"];
                    return new JsonResult(new { validationResponse = validationCode });
                }
                else if(EventTypeNotification)
                {
                    if(IsCloudEvent(jsonContent))
                    {
                        var notificationEvents = JArray.Parse(jsonContent);
                        foreach(var eventItem in notificationEvents)
                        {
                            var notificationEvent = JsonSerializer.Deserialize<GridEvent<dynamic>>(eventItem.ToString());
                            if(notificationEvent != null)
                            {
                                await _hubContext.Clients.All.SendAsync(
                                    "gridupdate",
                                    notificationEvent.Id,
                                    notificationEvent.EventType,
                                    notificationEvent.Subject,
                                    notificationEvent.EventTime.ToLongTimeString(),
                                    eventItem.ToString()
                                );
                            }
                        }
                        return Ok();
                    }
                    return await HandleEventGridEvents(jsonContent);
                }
            }
            return BadRequest();
        }

        private static bool IsCloudEvent(string jsonContent)
        {
            // Cloud events are sent one at a time, while Grid events
            // are sent in an array. As a result, the JObject.Parse will 
            // fail for Grid events. 
            try
            {
                // Attempt to read one JSON object. 
                var eventData = JObject.Parse(jsonContent);

                // Check for the spec version property.
                var version = eventData["specversion"].Value<string>();
                if (!string.IsNullOrEmpty(version)) return true;
            }
            catch (Exception e)
            {
                Console.WriteLine(e);
            }

            return false;
        }

        private async Task<IActionResult> HandleEventGridEvents(string jsonContent)
        {
            var events = JArray.Parse(jsonContent);
            foreach (var e in events)
            {
                // Invoke a method on the clients for an event grid notiification.                        
                var details = JsonSerializer.Deserialize<GridEvent<dynamic>>(e.ToString());
                await this._hubContext.Clients.All.SendAsync(
                    "gridupdate",
                    details.Id,
                    details.EventType,
                    details.Subject,
                    details.EventTime.ToLongTimeString(),
                    e.ToString());
            }
            return Ok();
        }
    }
}